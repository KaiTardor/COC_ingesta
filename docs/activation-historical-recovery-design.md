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
la unicidad de `clan_tag` se garantiza con MERGE (rama WHEN MATCHED sin efecto).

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
WHEN MATCHED THEN UPDATE SET t.updated_at = t.updated_at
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

Registration is idempotent because the merge matches on `clan_tag` and the
matched branch is a no-op update. Delta serializes concurrent MERGEs; a
loser of a write conflict must retry (Delta raises
`ConcurrentModificationException`). `WHEN MATCHED THEN DO NOTHING` is NOT
supported by Databricks (validated against DEV).

## 4. Bounded claim (single serialized consumer)

Validated against DEV. The claim is one guarded UPDATE; the outer
`request_status = 'QUEUED'` condition makes a concurrent claim a no-op
for already-claimed rows:

```sql
UPDATE dev_coc.control.clan_war_recovery_requests
SET request_status = 'RUNNING',
    recovery_status = 'in_progress',
    run_id = '<run_id>',
    claim_expires_at = '<claim_expires_at>',
    attempt_count = coalesce(attempt_count, 0) + 1,
    last_attempt_at = current_timestamp(),
    updated_at = current_timestamp()
WHERE request_id IN (
    SELECT request_id
    FROM dev_coc.control.clan_war_recovery_requests
    WHERE request_status = 'QUEUED'
      AND (not_before_at IS NULL OR not_before_at <= current_timestamp())
    ORDER BY priority, request_id
    LIMIT 5
)
  AND request_status = 'QUEUED';
```

Claimed rows are read back by `run_id`. A single serialized consumer
(`concurrency: group: coc-pipeline`) avoids concurrent claims; the guard
is the second line of defence.

### Queue reliability fields

- `run_id`: claim owner (the pipeline run processing the request).
- `claim_expires_at`: claim expiration (72 h, the same as the run deadline).
- `last_recovered_month`: persistent checkpoint of the last fully covered
  month; later claims skip months at or before it.
- `attempt_count` / `last_attempt_at` / `next_attempt_at`: retry metadata.
- `last_error_code` / `last_error_message`: error reporting.

Interrupted RUNNING requests are recovered by `release_expired_requests`
(claim expired -> QUEUED, or EXPIRED once `attempt_count >= 3`), so an
interrupted request is never processed twice concurrently. A DONE or
EXPIRED clan can be reopened (`reopen_request_sql`) when circumstances
change; already recovered months are not re-queried.

## 4b. Pipeline repairs for cycles past EXPORTED

For runs that already uploaded files or started Bronze/dbt, do not
expire them automatically. Recovery is via the existing machinery:

```
python -m scripts.orchestration.recuperar_pipeline --run-id <run_id> --execute
```

(partial batches/captures are resumed; `recover_batch` / `recover_cycle`
advance them safely). If the same error keeps blocking ordinary workflows
after a reviewed repair, the documented escalation is:

```
python -m scripts.orchestration.recuperar_pipeline \
    --expire-run-id <run_id> --execute --reason "<motivo>"
```

This marks the run EXPIRED (terminal for scheduling) without deleting the
row or its batches; the run can still be repaired later with `--run-id`.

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
Then `finalize_run_request` sets `request_status`: `DONE` for
`recovered`/`inaccessible`, `QUEUED` for `partial`/`temporary_failure`
(remaining work returns to the queue, checkpoint preserved), and
`EXPIRED` once `attempt_count` reaches 3.

## 7. Scheduling and fairness

`warlog.yml` keeps its ordinary scheduled job unchanged and adds a second
job (`recovery`, `needs: run-pipeline`) that calls the same reusable
pipeline with `mode: recovery`. Both ordinary executions per day are
preserved; recovery runs only after ordinary ingestion, never instead of
it, and never for every user request.

- `prepare --mode recovery` first resumes any pending cycle (pipeline
  consistency), then claims at most one request.
- The recovery job is bounded (`max_requests`, 429 cap, closed-month
  window, run deadline and attempt cap), and pending requests stay queued
  when nothing can run.
- Requests are FIFO by `priority, request_id`: newly activated clans join
  the queue without starving older ones.
- A failed recovery cannot starve later ordinary runs: it is a separate
  run, expired by attempts/deadline while in STARTED/EXTRACTED, and a
  reviewed escalation exists for cycles stuck past EXPORTED.
