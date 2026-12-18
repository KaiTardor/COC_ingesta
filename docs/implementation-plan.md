# Implementation plan: activation-triggered historical recovery

Reference design: `docs/activation-historical-recovery-design.md`.
Schema: `dev_coc.control.clan_war_recovery_requests` (see DDL) plus
`run_attempts` / `deadline_at` on `control.pipeline_runs`.

Order (each item independently testable; DEV only).

## 1. Schema (done — files under COC_Medallion/infra/databricks)

- 03_add_pipeline_runs_bounds.{dev,pro}.sql
- 04_create_clan_war_recovery_requests.{dev,pro}.sql

Run manually in Databricks DEV (see the SQL files).

## 1b. Starvation guard (done on the PR #8 branch, pushed)

- `control.pipeline_runs` gains `run_attempts` (cap `MAX_RUN_ATTEMPTS=3`)
  and `deadline_at` (historical runs get a 72 h deadline).
- `attempt_run()`, `expire_run()`, `pending_runs()` excluding `EXPIRED`.
- `prepare`/`process_step` expire overdue cycles only while they are in
  STARTED/EXTRACTED; later stages are never expired.

## 2. Python: request registry

New module `scripts/tracking/recovery_requests.py` (COC_ingesta):

- `register_request(...)` — idempotent MERGE (matched branch is a no-op
  update; Databricks has no DO NOTHING).
- Executed claim (`UPDATE ... WHERE request_id IN (SELECT ... LIMIT N)
  AND request_status='QUEUED'`), release of expired claims with attempt
  cap, and `finalize_run_request` from capture coverage.

Tests: idempotent duplicate registration; claim selects at most N and marks
RUNNING; expired requests are excluded.

## 3. Registration hooks

- `scripts/tracking/activar_clan.py` and `scripts/tracking/procesar_solicitudes.py`
  call `register_request` for every clan that becomes active (after the
  activation MERGE).
- Worker `worker/activation/index.mjs`: after a successful activation
  statement, insert the request row (or call a backend helper; avoid
  duplicating SQL).

## 4. Consumption in the scheduled warlog pipeline

- In `scripts/orchestration/pipeline.py:start_tracking_flow` (or
  `pipeline_steps.prepare`), after the ordinary due-clan selection, claim up
  to N queued requests (default N=5) and merge their clan tags into the run
  worklist (deduped; ordinary due clans keep priority).
- Each request is executed as one bounded historical run (months from
  `historical_months(months_from, months_to)`; budget from max_requests,
  429 cap from max_429_retries) using the reuse built in the PR #8 work
  (RequestUsage budget, bounded 429 retries, resumable `extract_cycle`,
  status-aware `clan_captured`).
- Months already recovered for that clan are excluded (check the export
  index / local export root for published war records for the tag).
- After the run, recompute per-month coverage from captures and set the
  request status: DONE (recovered/partial), EXPIRED (attempt cap hit),
  or temporary_failure/inaccessible if no progress was possible.

## 5. Starvation guard (PR #8 hardening, code already in the PR worktree)

- `run_attempts` cap (MAX_RUN_ATTEMPTS=3) via `attempt_run()`;
- `deadline_at` (72 h for historical runs) via `expire_run()`;
- `pending_runs()` excludes EXPIRED;
- expiry only for cycles still in STARTED/EXTRACTED; later stages are
  never expired.

## 6. ClanReport status surface

New public view `clan-recovery` (see `web/public_views.py` `build_views`)
keyed by clan tag, with request_status/recovery_status/month coverage;
frontend lazy fetch in the clan profile.

## 7. Validation (DEV only)

- Unit tests for registry, claim, and status transitions (mocked SQL).
- End-to-end DEV cycle: activate a clan with no normal-war history (but with
  CWL history), confirm the scheduled warlog pipeline processes its
  recovery request, the recovered wars appear in the published app, and
  scheduled ingestion continues meanwhile.
