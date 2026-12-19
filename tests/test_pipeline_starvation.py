import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import scripts.orchestration.pipeline_state as state
from scripts.orchestration.pipeline_state import (
    MAX_RUN_ATTEMPTS,
    attempt_run,
    expire_run,
    pending_runs,
)


def failed_run(attempts=0):
    return {"run_id": "run", "status": "FAILED", "run_attempts": attempts}


def running_run():
    return {"run_id": "run", "status": "RUNNING", "run_attempts": 1}


class TestAttemptRun(unittest.TestCase):
    def test_attempt_run_reads_databricks_counters_as_integers(self):
        def db_row(status, attempts):
            values = {"run_id": "run", "status": status, "run_attempts": attempts, "seasons": '[]'}
            return [[values.get(column) for column in state.RUN_COLUMNS]]

        with patch.object(state, "execute_sql", side_effect=[
            db_row("FAILED", "0"), [], db_row("RUNNING", "1"), db_row("RUNNING", "1"),
        ]):
            result = attempt_run("run")

        self.assertEqual(result["status"], "RUNNING")
        self.assertEqual(result["run_attempts"], 1)

    def test_attempt_run_increments_attempts(self):
        with patch.object(state, "get_run", side_effect=[failed_run(0), running_run()]):
            with patch.object(state, "execute_sql", return_value=[["1"]]) as execute:
                with patch.object(state, "confirm_transition"):
                    result = attempt_run("run")

        execute.assert_called_once()
        self.assertEqual(result["status"], "RUNNING")
        self.assertEqual(result["run_attempts"], 1)

    def test_attempt_run_handles_null_run_attempts(self):
        # Las filas existentes de pipeline_runs tienen run_attempts NULL
        # tras la extensión del schema; deben contarse desde cero.
        null_run = {"run_id": "run", "status": "FAILED", "run_attempts": None}
        after = {"run_id": "run", "status": "RUNNING", "run_attempts": 1}

        with patch.object(state, "get_run", side_effect=[null_run, after]):
            with patch.object(state, "execute_sql", return_value=[["1"]]) as execute:
                with patch.object(state, "confirm_transition"):
                    result = attempt_run("run")

        execute.assert_called_once()
        sql = execute.call_args[0][0]
        self.assertIn("coalesce(run_attempts, 0)", sql)
        self.assertEqual(result["run_attempts"], 1)

    def test_attempt_run_returns_none_at_cap(self):
        run = {"run_id": "run", "status": "FAILED", "run_attempts": MAX_RUN_ATTEMPTS}

        with patch.object(state, "get_run", return_value=run):
            self.assertIsNone(attempt_run("run"))


class TestExpireRun(unittest.TestCase):
    def test_expire_run_marks_terminal(self):
        run = {"run_id": "run", "status": "RUNNING", "deadline_at": None}

        expired = dict(run, status="EXPIRED")

        with patch.object(state, "get_run", side_effect=[run, expired]):
            with patch.object(state, "execute_sql", return_value=[["1"]]) as execute:
                with patch.object(state, "require_one"):
                    result = expire_run("run", "DEADLINE", "caducado")

        execute.assert_called_once()
        self.assertEqual(result["status"], "EXPIRED")

    def test_expire_run_is_idempotent(self):
        run = {"run_id": "run", "status": "EXPIRED"}

        with patch.object(state, "get_run", return_value=run):
            self.assertEqual(expire_run("run", "DEADLINE", "x")["status"], "EXPIRED")


class TestPendingRunsExcludesExpired(unittest.TestCase):
    def test_pending_runs_sql_excludes_expired(self):
        with patch.object(state, "execute_sql", return_value=[]) as execute:
            pending_runs()

        sql = execute.call_args[0][0]
        self.assertIn("status not in ('SUCCESS', 'EXPIRED')", sql)


def past_deadline():
    return (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()


def future_deadline():
    return (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()


class TestRunOverdue(unittest.TestCase):
    def test_run_expired_detects_past_deadline(self):
        from scripts.orchestration.pipeline_steps import run_expired

        run = {"run_id": "run", "deadline_at": past_deadline(), "stage": "STARTED"}
        self.assertTrue(run_expired(run))

    def test_run_expired_ignores_missing_deadline(self):
        from scripts.orchestration.pipeline_steps import run_expired

        run = {"run_id": "run"}
        self.assertFalse(run_expired(run))

    def test_run_expired_false_for_future_deadline(self):
        from scripts.orchestration.pipeline_steps import run_expired

        run = {"run_id": "run", "deadline_at": future_deadline(), "stage": "STARTED"}
        self.assertFalse(run_expired(run))

    def test_run_expired_false_for_late_stage(self):
        from scripts.orchestration.pipeline_steps import run_expired

        run = {"run_id": "run", "deadline_at": past_deadline(), "stage": "EXPORTED"}
        self.assertFalse(run_expired(run))
