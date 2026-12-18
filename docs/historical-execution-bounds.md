# Historical execution bounds (review note)

This note records which bounds were implemented on the `feature/warlog-historico`
branch and which require a control-table schema extension that cannot be created
from this repository.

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

## Outstanding: run-level attempts and deadlines

`pending_runs()` treats every non-`SUCCESS` run as pending, so a historical run
that keeps failing (for example by the new attempt caps) can block ordinary
warlog/currentwar/CWL ingestion indefinitely. The existing control tables do
not have run-level attempt counters or deadlines. The required (schema-side)
extension is:

1. `control.pipeline_runs` gains `run_attempts INT` (default 0) and, for
   historical runs, `deadline_at TIMESTAMP`.
2. New helpers next to `resume_run`/`fail_run`:
   - `attempt_run(run_id)`: CAS increment while
     `status='FAILED' and attempts < MAX_RUN_ATTEMPTS` (3, matching
     `MAX_JOB_ATTEMPTS`); otherwise no-op.
   - `expire_run(run_id)`: terminal `status='EXPIRED'` with
     `error_stage='DEADLINE'`, leaving `stage` unchanged.
3. `pending_runs()` becomes `where status not in ('SUCCESS','EXPIRED')`.
4. `process_step`/`prepare` check `deadline_at` from the run context (or run
   row) before resuming and call `expire_run` when overdue.

This was not implemented here because the control table cannot be altered from
this repository; it requires the Databricks schema change by the DBA/owner.
