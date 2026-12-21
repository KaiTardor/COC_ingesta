import unittest

from pathlib import Path
from tempfile import TemporaryDirectory

from types import SimpleNamespace
from unittest.mock import patch

from scripts.orchestration import cwl_recovery

ROW = {
    "request_id": "ccwl-2RQJJRYLU",
    "clan_tag": "#2RQJJRYLU",
    "months": ["2026-10"],
    "max_requests": 3000,
    "max_429_retries": 2,
    "last_recovered_month": None,
}


def context(**overrides):
    value = {
        "run_id": "run",
        "capture_root": "/tmp/captures",
        "seasons": ["2026-10"],
        "cwl_recovery_requests": [dict(ROW)],
        "cwl_attempted": ["#2RQJJRYLU"],
        "cwl_expected_rounds": {"#2RQJJRYLU|2026-10": 7},
        "created_at": "2026-12-20T00:00:00+00:00",
    }
    value.update(overrides)
    return value


def partial_group():
    """7 rondas programadas, 3 finalizadas y 4 todavía sin guerra."""

    clans = ["#2RQJJRYLU", "#2B", "#2C", "#2D"]
    pairs = [("#2RQJJRYLU", "#2B"), ("#2C", "#2D"),
             ("#2RQJJRYLU", "#2C"), ("#2B", "#2D"),
             ("#2RQJJRYLU", "#2D"), ("#2B", "#2C")]
    rounds = [{"warTags": [
        {"tag": f"#W{round_number * 2 + index + 1}", "season": "2026-12-01", "state": "warEnded",
         "teamSize": 15,
         "clan": {"tag": a, "members": [{"tag": "#P1", "attacks": []}]},
         "opponent": {"tag": b, "members": [{"tag": "#P2", "attacks": []}]}}
        for index, (a, b) in enumerate(pairs[round_number * 2:round_number * 2 + 2])
    ]} for round_number in range(3)]
    rounds += [{"warTags": ["#0"]} for _ in range(4)]
    return {
        "state": "inWar", "season": "2026-12-01",
        "warLeague": {"id": 48000019, "name": "Titan League III"},
        "clans": [{"tag": tag, "members": []} for tag in clans],
        "rounds": rounds,
    }


class TestCwlRecoveryClassification(unittest.TestCase):
    def classify(self, ctx, finished=7, coverage=None, interrupted=False):
        with patch.object(cwl_recovery, "finished_wars", return_value=finished), \
                patch("scripts.extraction.clashk_cwl.existing_coverage",
                      return_value=coverage or {}):
            return cwl_recovery.classify(ctx, interrupted=interrupted)

    def test_complete_coverage_is_recovered(self):
        self.assertEqual(
            self.classify(context()),
            [("ccwl-2RQJJRYLU", "recovered", "2026-10", True)],
        )

    def test_listed_season_without_wars_is_not_recovered(self):
        self.assertEqual(
            self.classify(context(), finished=0)[0][1],
            "temporary_failure",
        )

    def test_partial_coverage_stays_partial(self):
        self.assertEqual(
            self.classify(context(), finished=4)[0][1],
            "partial",
        )

    def test_provider_404_is_unavailable_and_terminal(self):
        ctx = context(cwl_unavailable={"#2RQJJRYLU": {"2026-10": "provider_404"}})
        self.assertEqual(self.classify(ctx, finished=0)[0][1], "unavailable")

    def test_access_error_is_temporary(self):
        ctx = context(cwl_failures={"#2RQJJRYLU": {"season": "2026-10", "error": "HTTP 403"}})
        self.assertEqual(self.classify(ctx, finished=0)[0][1], "temporary_failure")

    def test_interruption_keeps_requests_pending(self):
        self.assertEqual(
            self.classify(context(), interrupted=True),
            [("ccwl-2RQJJRYLU", "temporary_failure", None, True)],
        )

    def test_not_attempted_keeps_pending_without_charging(self):
        ctx = context(cwl_attempted=[])
        self.assertEqual(self.classify(ctx), [("ccwl-2RQJJRYLU", "pending", None, False)])


class TestCwlRecoveryCoverageSkip(unittest.TestCase):
    def test_complete_seasons_skip_before_clashking(self):
        ctx = context(
            seasons=["2026-06", "2026-07"],
            cwl_recovery_requests=[{**ROW, "months": ["2026-06", "2026-07"]}],
            cwl_attempted=[],
            cwl_expected_rounds={},
            created_at="2099-01-01T00:00:00+00:00",
        )
        client = object()
        with patch.object(cwl_recovery, "_load_groups", return_value={}), \
                patch.object(cwl_recovery, "_season_root", return_value=Path("/tmp/captures/season")), \
                patch.object(cwl_recovery, "resolve_data_path", return_value=Path("/tmp/captures")), \
                patch("scripts.orchestration.cwl_recovery.save_context"), \
                patch("scripts.extraction.clashk_cwl.ClashKingClient", return_value=client), \
                patch("scripts.extraction.clashk_cwl.existing_coverage",
                      return_value={("#2RQJJRYLU", "2026-06"): 7, ("#2RQJJRYLU", "2026-07"): 7}), \
                patch("scripts.extraction.clashk_cwl.seasons") as seasons, \
                patch("scripts.extraction.clashk_cwl.capture_group") as capture:
            attempted = cwl_recovery.extract(ctx)

        self.assertEqual(attempted, 1)
        seasons.assert_not_called()
        capture.assert_not_called()
        self.assertEqual(ctx["cwl_expected_rounds"]["#2RQJJRYLU|2026-06"], 7)
        self.assertEqual(ctx["cwl_expected_rounds"]["#2RQJJRYLU|2026-07"], 7)

    def test_incomplete_season_is_fetched_with_the_real_capture_signature(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            ctx = context(
                capture_root=directory,
                seasons=["2026-12"],
                cwl_recovery_requests=[{**ROW, "months": ["2026-12"]}],
                cwl_attempted=[],
                cwl_expected_rounds={},
                created_at="2099-01-01T00:00:00+00:00",
            )
            payload = partial_group()
            client = type("C", (), {"get": lambda self, path: payload})()
            with patch.object(cwl_recovery, "_load_groups", return_value={}), \
                    patch.object(cwl_recovery, "resolve_data_path", return_value=root), \
                    patch("scripts.orchestration.cwl_recovery.save_context"), \
                    patch("scripts.extraction.clashk_cwl.ClashKingClient", return_value=client), \
                    patch("scripts.extraction.clashk_cwl.existing_coverage",
                          return_value={("#2RQJJRYLU", "2026-12"): 3}), \
                    patch("scripts.extraction.clashk_cwl.seasons",
                          return_value={"2026-12": {"season": "2026-12"}}):
                attempted = cwl_recovery.extract(ctx)

            self.assertEqual(attempted, 1)
            self.assertEqual(ctx["cwl_expected_rounds"]["#2RQJJRYLU|2026-12"], 7)
            self.assertTrue((root / "2026-12" / "manifest.json").is_file())
            with patch("scripts.orchestration.cwl_recovery.resolve_data_path", return_value=root), \
                    patch("scripts.extraction.clashk_cwl.existing_coverage", return_value={}):
                outcome = cwl_recovery.classify(ctx)[0]
            self.assertEqual(outcome[0], "ccwl-2RQJJRYLU")
            self.assertEqual(outcome[1], "partial")
            self.assertIsNone(outcome[2])


    def test_pending_run_keeps_requests_and_attempts(self):
        ctx = context()
        pending = {"pipeline": "cwl", "run_id": "e51df6b5-3b61-464b-a03c-5f2cf9b976b1"}
        with patch("scripts.orchestration.pipeline_state.pending_runs", return_value=[pending]), \
                patch("scripts.orchestration.run_context.load_context", return_value=ctx):
            prepared = cwl_recovery.prepare_recovery(
                SimpleNamespace(),
                lambda run_id, action: {"run_id": run_id, "has_work": True},
            )
        self.assertEqual(prepared["run_id"], pending["run_id"])
        self.assertEqual(ctx["cwl_recovery_requests"][0]["request_id"], "ccwl-2RQJJRYLU")
        self.assertEqual(ctx["cwl_attempted"], ["#2RQJJRYLU"])


class TestCwlRecoveryExportRegistration(unittest.TestCase):
    def test_exported_batches_are_registered_with_the_run(self):
        import contextlib
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "2026-10").mkdir()
            (root / "2026-10" / "manifest.json").write_text("{}")
            ctx = context(capture_root=directory)
            registered = []
            with patch("scripts.export.export_cwl.export", return_value="/tmp/lote") as export, \
                    patch("scripts.batches.ingestar_lote.single_runner",
                          side_effect=lambda: contextlib.nullcontext()), \
                    patch("scripts.common.files.lock_root",
                          side_effect=lambda *a, **k: contextlib.nullcontext()), \
                    patch("scripts.orchestration.pipeline_state.register_batch",
                          side_effect=lambda run_id, folder: registered.append((run_id, folder))), \
                    patch("scripts.orchestration.pipeline_state.get_batches", return_value=[{"season": "2026-10", "batch": "lote_001"}]), \
                    patch("scripts.orchestration.cwl_recovery.resolve_data_path", return_value=root):
                cwl_recovery.export_cycle(ctx)

            export.assert_called_once()
            self.assertEqual(registered, [("run", "/tmp/lote")])

    def test_exported_captures_without_a_batch_fail_the_run(self):
        import contextlib
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "2026-10").mkdir()
            (root / "2026-10" / "manifest.json").write_text("{}")
            ctx = context(capture_root=directory)
            with patch("scripts.export.export_cwl.export", return_value="/tmp/lote"), \
                    patch("scripts.batches.ingestar_lote.single_runner",
                          side_effect=lambda: contextlib.nullcontext()), \
                    patch("scripts.common.files.lock_root",
                          side_effect=lambda *a, **k: contextlib.nullcontext()), \
                    patch("scripts.orchestration.pipeline_state.register_batch"), \
                    patch("scripts.orchestration.pipeline_state.get_batches", return_value=[]), \
                    patch("scripts.orchestration.cwl_recovery.resolve_data_path", return_value=root):
                with self.assertRaises(RuntimeError) as error:
                    cwl_recovery.export_cycle(ctx)
            self.assertIn("ningún lote registrado", str(error.exception))


class TestCwlRecoveryMonthValidation(unittest.TestCase):
    def test_cwl_window_accepts_current_month(self):
        from scripts.orchestration.warlog_historical import historical_months, month_range
        from datetime import datetime, timezone

        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        with patch("scripts.orchestration.warlog_historical.current_month", return_value="2026-12"):
            with self.assertRaises(ValueError):
                historical_months("2026-11", "2026-12")
            self.assertEqual(month_range("2026-11", "2026-12"), ["2026-11", "2026-12"])


if __name__ == "__main__":
    unittest.main()
