import unittest
from pathlib import Path

from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts.orchestration import pipeline_steps, warlog_historical


class TestWarlogHistorical(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(
            historical_month="2026-09",
            historical_end_month=None,
            max_clans=25,
            max_requests=3000,
            max_429_retries=2,
            dry_run=True,
        )

    @patch.object(warlog_historical, "current_month", return_value="2026-12")
    def test_only_closed_months_are_accepted(self, _):
        months = warlog_historical.historical_months
        self.assertEqual(months("2026-09", "2026-11"), ["2026-09", "2026-10", "2026-11"])
        self.assertEqual(months("2025-12", "2026-01"), ["2025-12", "2026-01"])
        for start, end in [("2026-09", "2026-12"), ("2026-10", "2026-09")]:
            with self.subTest(start=start, end=end), self.assertRaises(ValueError):
                months(start, end)

    @patch.object(warlog_historical, "current_month", return_value="2026-12")
    @patch.object(warlog_historical, "pending_runs")
    @patch.object(warlog_historical, "cwl_tracked_clans", return_value=["#PQL"])
    @patch.object(warlog_historical, "inspect_history", return_value=[{"new": 1}])
    @patch.object(warlog_historical.normal_wars_daily, "start_cycle")
    def test_dry_run_does_not_create_operational_state(
        self, start_cycle, inspect_history, tracked_clans, pending_runs, _
    ):
        result = warlog_historical.prepare_historical(self.args, Mock())

        self.assertFalse(result["has_work"])
        self.assertEqual(result["status"], "DRY_RUN")
        self.assertEqual(result["history"], [{"new": 1}])
        tracked_clans.assert_called_once_with(limit=25)
        inspect_history.assert_called_once_with(
            ["2026-09"], ["#PQL"], max_requests=3000, max_429_retries=2
        )
        pending_runs.assert_not_called()
        start_cycle.assert_not_called()

    @patch.object(warlog_historical, "current_month", return_value="2026-12")
    @patch.object(warlog_historical, "pending_runs", return_value=[])
    @patch.object(warlog_historical, "cwl_tracked_clans", return_value=["#PQL"])
    @patch.object(warlog_historical.normal_wars_daily, "start_cycle", return_value="run")
    def test_live_run_marks_context_as_historical(self, start_cycle, *_):
        self.args.dry_run = False
        result = Mock()

        warlog_historical.prepare_historical(self.args, result)

        start_cycle.assert_called_once_with(
            ["2026-09"], ["#PQL"], historical=True, api_budget=3000, max_429_retries=2
        )
        result.assert_called_once_with("run", "prepare")

    @patch.object(pipeline_steps, "advance_run")
    @patch.object(pipeline_steps, "sync_tracking")
    @patch.object(warlog_historical.normal_wars_daily.subprocess, "run")
    def test_historical_finalize_does_not_update_tracking(self, run, sync, advance):
        historical = {"historical": True, "clans": ["#PQL"]}
        pipeline_steps.finalize({"run_id": "run", "pipeline": "warlog"}, historical)

        run.assert_not_called()
        sync.assert_not_called()
        advance.assert_called_once_with("run", "COMPLETED")


class TestWarlogHistoricalGuards(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(
            historical_month="2026-09",
            historical_end_month=None,
            max_clans=25,
            max_requests=3000,
            max_429_retries=2,
            dry_run=False,
        )

    @patch.object(warlog_historical, "pending_runs", return_value=[{"pipeline": "cwl", "run_id": "x"}])
    def test_conflicting_pending_run_raises(self, pending_runs):
        with self.assertRaises(RuntimeError):
            warlog_historical.prepare_historical(self.args, Mock())

    @patch.object(warlog_historical, "pending_runs", return_value=[{"pipeline": "warlog", "run_id": "x"}])
    @patch.object(warlog_historical, "load_context", return_value={"historical": False, "seasons": ["2026-09"]})
    def test_pending_run_without_historical_raises(self, load_context, pending_runs):
        with self.assertRaises(RuntimeError):
            warlog_historical.prepare_historical(self.args, Mock())

    @patch.object(warlog_historical, "pending_runs", return_value=[{"pipeline": "warlog", "run_id": "x"}])
    @patch.object(warlog_historical, "load_context", return_value={"historical": True, "seasons": ["2026-10"]})
    def test_matching_historical_run_with_other_months_raises(self, load_context, pending_runs):
        with self.assertRaises(RuntimeError):
            warlog_historical.prepare_historical(self.args, Mock())

    @patch.object(warlog_historical, "pending_runs", return_value=[{"pipeline": "warlog", "run_id": "x"}] * 2)
    def test_multiple_pending_runs_raise(self, pending_runs):
        with self.assertRaises(RuntimeError):
            warlog_historical.prepare_historical(self.args, Mock())

    @patch.object(warlog_historical, "pending_runs", return_value=[{"pipeline": "warlog", "run_id": "x"}])
    @patch.object(warlog_historical, "load_context", return_value={"historical": True, "seasons": ["2026-09"]})
    @patch.object(warlog_historical, "cwl_tracked_clans", return_value=[])
    def test_matching_historical_run_is_resumed(self, tracked_clans, load_context, pending_runs):
        result = Mock()

        warlog_historical.prepare_historical(self.args, result)

        result.assert_called_once_with("x", "prepare")
        tracked_clans.assert_not_called()


class TestWarlogHistoricalInspection(unittest.TestCase):
    @patch.object(warlog_historical, "select_pending_wars", return_value=([], {
        "new": 0, "modified": 0, "unchanged": 0, "older": 0,
    }))
    @patch.object(warlog_historical, "read_exported_batches", return_value=({}, {}))
    @patch.object(warlog_historical, "read_captures", return_value=([], [
        {"payload": {"status": "ok", "history_reaches_month_start": True}},
        {"payload": {"status": "ok", "history_reaches_month_start": False}},
        {"payload": {"status": "http_429", "history_reaches_month_start": False}},
    ]))
    def test_inspect_month_partitions_observations(self, read_captures, previous, stats):
        result = warlog_historical.inspect_month(Path("."), "2026-09")

        self.assertEqual(result["available"], 0)
        self.assertEqual(result["reaches_start"], 1)
        self.assertEqual(result["without_start"], 1)
        self.assertEqual(result["failed"], 1)
        self.assertEqual(result["new"], 0)
