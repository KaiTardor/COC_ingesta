import unittest

from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts.orchestration import pipeline_steps, warlog_historical


class TestWarlogHistorical(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(
            historical_month="2026-09",
            historical_end_month=None,
            max_clans=25,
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
        inspect_history.assert_called_once_with(["2026-09"], ["#PQL"])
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

        start_cycle.assert_called_once_with(["2026-09"], ["#PQL"], historical=True)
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
