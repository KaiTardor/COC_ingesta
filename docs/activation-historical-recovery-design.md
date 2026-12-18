# Activation-triggered historical normal-war recovery — design

Status: design + schema. Implementation plan: `docs/implementation-plan.md`.

## 1. New state: `control.clan_war_recovery_requests`

DDL (Dev; PRO variant replaces `dev_coc` with `pro_coc`):

```sql
CREATE TABLE IF NOT EXISTS dev_coc.control.clan_war_recovery_requests (
    request_id string not null,
    clan_tag string not null,
    request_status string not null,      -- QUEUED | RUNNING | DONE | EXPIRED
    recovery_status string not null,     -- pending | in_progress | recovered | partial | inaccessible | temporary_failure
    priority int not null,
    not_before_at timestamp,
    activation_started_at timestamp,
    months_from string not null,
    months_to string,
    max_requests int not null,
    max_429_retries int not null,
    warlog_from timestamp,
    attempt_count int not null,
    last_attempt_at timestamp,
    next_attempt_at timestamp,
    last_error_code string,
    last_error_message string,

    run_id string,
    claim_expires_at timestamp,
    last_recovered_month string,

    created_at timestamp not null,
    updated_at timestamp not null
)
```

Sin constraints: Databricks trata PRIMARY KEY/UNIQUE como informativas;
la unicidad de `clan_tag` se garantiza con MERGE (WHEN MATCHED THEN DO NOTHING).

Schema files: `infra/databricks/04_create_clan_war_recovery_requests.dev.sql`
and `.pro.sql` in the COC_Medallion clone.

## 2. pipeline_runs extensions (starvation guard)

`run_attempts int` (max attempts: 3) and `deadline_at timestamp`
(null = no deadline) on `dev_coc.control.pipeline_runs`; see
`infra/databricks/03_add_pipeline_runs_bounds.dev.sql`.
`pending_runs()` excludes terminal `EXPIRED` runs. `attempt_run()` counts
resumes; `expire_run()` marks `EXPIRED` only for cycles still in
STARTED/EXTRACTED (partial captures, nothing uploaded). Cycles past
EXPORTED/BRONZE_LOADED/DBT_BUILT are never expired.

## 3. Idempotent registration (Databricks MERGE; no PK/UNIQUE)

```sql
MERGE INTO dev_coc.control.clan_war_recovery_requests t
USING (
    SELECT
        'chw-' || upper(replace(clan_tag, '#', '')) AS request_id,
        clan_tag,
        'QUEUED' AS request_status,
        'pending' AS recovery_status,
        1 AS priority,
        null AS not_before_at,
        current_timestamp() AS activation_started_at,
        '2026-09' AS months_from,
        null AS months_to,
        3000 AS max_requests,
        2 AS max_429_retries,
        null AS warlog_from,
        0 AS attempt_count,
        null AS last_attempt_at,
        null AS next_attempt_at,
        null AS last_error_code,
        null AS last_error_message,
        null AS run_id,
        null AS claim_expires_at,
        null AS last_recovered_month,
        current_timestamp() AS created_at,
        current_timestamp() AS updated_at
    FROM (select '#AAA' as clan_tag) s
) src
ON t.clan_tag = src.clan_tag
WHEN MATCHED THEN DO NOTHING
WHEN NOT MATCHED THEN INSERT (
    request_id, clan_tag, request_status, recovery_status, priority,
    activation_started_at, months_from, max_requests, max_429_retries,
    attempt_count, created_at, updated_at
) VALUES (
    src.request_id, src.clan_tag, src.request_status, src.recovery_status,
    src.priority, src.activation_started_at, src.months_from,
    src.max_requests, src.max_429_retries, src.attempt_count,
    src.created_at, src.updated_at
);
```

Registration is idempotent because the merge matches on `clan_tag`.

## 4. Bounded claim (single serialized consumer)

Claiming is done in two steps so that concurrent consumers cannot double
claim the same request:

```sql
CREATE OR REPLACE TEMPORARY TABLE claimed_requests AS
SELECT request_id
FROM dev_coc.control.clan_war_recovery_requests
WHERE request_status = 'QUEUED'
ORDER BY priority, request_id
LIMIT 5;

UPDATE dev_coc.control.clan_war_recovery_requests
SET request_status = 'RUNNING',
    recovery_status = 'in_progress',
    run_id = '<run_id>',
    claim_expires_at = '<claim_expires_at>',
    updated_at = current_timestamp()
WHERE request_id IN (SELECT request_id FROM claimed_requests)
  AND request_status = 'QUEUED';
```

Only rows that were still QUEUED are updated, so a concurrent claim is a
no-op for them.

## 4b. Pipeline repairs for cycles past EXPORTED

For runs that already uploaded files or started Bronze/dbt, do not
expire them. Recovery is via the existing machinery:
`python -m scripts.orchestration.recuperar_pipeline --run-id <run_id>`
(partial batches/captures are resumed; `recover_batch` /
`recover_cycle` advance them safely).

## 5. Months to recover

Reuse `historical_months(months_from, months_to)` (closed months only) and
intersect with months that already have published war records for the clan
(from the export index / local export root) so recovered months are not
re-queried.

## 6. Status transitions (from run captures)

After the bounded historical run finishes, recompute per month using
`read_captures` + `select_pending_wars`:
- all months ok with `history_reaches_month_start` → `recovered`
- some ok, some not → `partial`
- all inaccessible (http_403/http_404) → `inaccessible`
- any budget/429/error → `temporary_failure`
Then set `request_status = 'DONE'` (or `EXPIRED` when the attempt cap was hit).
