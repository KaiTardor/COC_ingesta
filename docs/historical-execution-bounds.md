# Historical execution bounds

This note records the bounds implemented on the `feature/warlog-historico`
branch. All of them are enforced by code; the control-table extension they
rely on has been applied in Databricks DEV.

## Implemented in this branch

- **API request budget**: `scripts/common/api.py` gains `RequestUsage`,
  `request_budget()`, `RequestBudgetExceeded` and `RateLimitExceeded`. The
  counter is inactive unless a budget is opened; `fetch_json` counts every
  `urlopen` attempt and enforces the limit before the next request.
- **Bounded HTTP 429 retries**: `--max-429-retries` (default 2) bounds the
  number of 429 responses per historical run. `RateLimitExceeded` is mapped to
  coverage status `http_429`; request-budget exhaustion maps to
  `budget_exhausted`.
- **Resumable extraction**: the budget is stored in the run context
  (`api_usage`), persisted with `save_context` after each clan, and
  `clan_captured(..., require_success=True)` (historical runs only) treats
  `http_429`, `budget_exhausted`, `error` and 5xx statuses as not captured, so
  those clans are re-queried on the next invocation.
- **Dry-run inspection**: `inspect_history` opens the same budget, reports only
  clans with complete captures (`captured_tags`), and `read_captures` accepts
  an explicit `tags` subset so partial manifests do not raise.
- **Bounded admission**: historical runs are bounded by the explicit closed
  month range, `max_clans` (default 25, 0 = all tracked clans) and
  `max_requests` (default 3000).
- **Run-level attempts**: `control.pipeline_runs.run_attempts` with
  `MAX_RUN_ATTEMPTS = 3`; `attempt_run()` counts resumes and returns `None` at
  the cap. Existing rows are NULL, so the increment uses
  `coalesce(run_attempts, 0) + 1`.
- **Execution deadline**: historical runs get `deadline_at` (72 h) in
  `start_cycle`.
- **Terminal state**: `expire_run()` marks a run `EXPIRED` and
  `pending_runs()` excludes `EXPIRED`, so an expired run no longer blocks
  warlog/currentwar/CWL ingestion.

## Safety rules

- A run is expired automatically only while it is in `STARTED` or
  `EXTRACTED` (partial captures, nothing uploaded). A cycle that reached
  `EXPORTED` or later is never expired automatically: files may already be
  uploaded or Bronze/dbt may have started.
- For those cycles, repair with:
  `python -m scripts.orchestration.recuperar_pipeline --run-id <id> --execute`
  (batches/captures are resumed safely).
- If a reviewed repair keeps failing and blocks ordinary workflows, the
  documented escalation is:
  `python -m scripts.orchestration.recuperar_pipeline --expire-run-id <id> --execute --reason "<motivo>"`.
  The row and its batches are preserved and the cycle can still be repaired
  later with `--run-id`.

## Schema (COC_Medallion, `infra/databricks/`)

- `03_add_pipeline_runs_bounds.{dev,pro}.sql`: `run_attempts int`,
  `deadline_at timestamp`. Databricks has no `ADD COLUMN IF NOT EXISTS`;
  the file documents the `DESCRIBE TABLE` precheck.
- `05_validate_control_schema.{dev,pro}.sql`: read-only post-migration checks.
