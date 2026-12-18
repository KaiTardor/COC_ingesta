import unittest

from unittest.mock import Mock, patch

from scripts.orchestration import pipeline


class TestStartTrackingFlowRecovery(unittest.TestCase):
    def setUp(self):
        patcher = patch.object(pipeline, "months_to_process", return_value=["2026-12"])
        patcher.start()
        self.addCleanup(patcher.stop)

        patcher = patch.object(pipeline, "pending_clans", return_value=["#ORD"])
        self.pending_clans = patcher.start()
        self.addCleanup(patcher.stop)

        patcher = patch.object(pipeline.normal_wars_daily, "start_cycle",
                               return_value="run")
        self.start_cycle = patcher.start()
        self.addCleanup(patcher.stop)

    def due(self, value):
        patcher = patch("scripts.tracking.recovery_requests.recovery_due",
                        return_value=value)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_ordinary_run_when_recovery_not_due(self):
        self.due(False)

        self.assertEqual(
            pipeline.start_tracking_flow("warlog", 250, True),
            "run",
        )
        self.start_cycle.assert_called_once_with(["2026-12"], ["#ORD"])

    def test_recovery_keeps_ordinary_priority_when_not_due(self):
        self.due(True)

        with patch.object(pipeline, "start_recovery_flow", return_value=None) as recovery:
            self.assertEqual(
                pipeline.start_tracking_flow("warlog", 250, True),
                "run",
            )

        recovery.assert_called_once()
        self.start_cycle.assert_called_once_with(["2026-12"], ["#ORD"])

    def test_recovery_run_replaces_ordinary_run_when_due(self):
        self.due(True)

        with patch.object(pipeline, "start_recovery_flow", return_value="recovery-run"):
            self.assertEqual(
                pipeline.start_tracking_flow("warlog", 250, True),
                "recovery-run",
            )

        self.start_cycle.assert_not_called()

    def test_non_warlog_flows_never_claim_recovery(self):
        with patch.object(pipeline, "start_recovery_flow") as recovery:
            with patch.object(pipeline.currentwar_cycle, "start_cycle",
                              return_value="run"):
                pipeline.start_tracking_flow("currentwar", 250, True)

        recovery.assert_not_called()

    def test_inspection_mode_does_not_claim(self):
        with patch.object(pipeline, "start_recovery_flow") as recovery:
            self.assertIsNone(pipeline.start_tracking_flow("warlog", 250, False))

        recovery.assert_not_called()


class TestStartRecoveryFlow(unittest.TestCase):
    ROW = {
        "request_id": "chw-AAA",
        "clan_tag": "#AAA",
        "months_from": "2026-09",
        "months_to": "2026-10",
        "max_requests": "3000",
        "max_429_retries": "2",
        "last_recovered_month": None,
    }

    def run_flow(self, row, start_cycle=None):
        with patch("scripts.tracking.recovery_requests.release_expired_requests"):
            with patch("scripts.tracking.recovery_requests.claim_requests",
                       return_value=[row] if row else []):
                with patch.object(pipeline.normal_wars_daily, "start_cycle",
                                  side_effect=start_cycle or (lambda *a, **k: "run")):
                    return pipeline.start_recovery_flow()

    def test_starts_bounded_historical_run(self):
        with patch("scripts.orchestration.warlog_historical.current_month",
                   return_value="2026-12"):
            result = self.run_flow(self.ROW)

        self.assertEqual(result, "run")

    def test_does_not_requery_recovered_months(self):
        row = dict(self.ROW, last_recovered_month="2026-09")
        start = Mock(return_value="run")

        with patch("scripts.orchestration.warlog_historical.current_month",
                   return_value="2026-12"):
            self.run_flow(row, start_cycle=start)

        self.assertEqual(start.call_args[0][0], ["2026-10"])

    def test_no_claim_returns_none(self):
        self.assertIsNone(self.run_flow(None))

    def test_failure_releases_claim(self):
        with patch("scripts.orchestration.warlog_historical.current_month",
                   return_value="2026-12"):
            with patch("scripts.common.databricks.execute_sql") as execute:
                with self.assertRaises(RuntimeError):
                    self.run_flow(
                        self.ROW,
                        start_cycle=Mock(side_effect=RuntimeError("boom")),
                    )

        sql = execute.call_args[0][0]
        self.assertIn("request_status = 'QUEUED'", sql)


class TestFinalizeRecovery(unittest.TestCase):
    def finalize(self, historical=True, clans=("#AAA",)):
        context = {
            "historical": historical,
            "clans": list(clans),
            "seasons": ["2026-09"],
            "capture_root": "root",
        }

        with patch("scripts.orchestration.pipeline_steps.advance_run"):
            with patch("scripts.orchestration.pipeline_steps.sync_tracking"):
                with patch("scripts.orchestration.pipeline_steps.get_batches",
                           return_value=[]):
                    with patch("scripts.orchestration.pipeline_steps.FLOWS") as flows:
                        flows.__getitem__.return_value.update_tracking = Mock()
                        with patch(
                            "scripts.tracking.recovery_requests.classify_captures",
                            return_value=("recovered", "2026-09"),
                        ) as classify:
                            with patch(
                                "scripts.tracking.recovery_requests.finalize_run_request",
                            ) as finalize:
                                from scripts.orchestration import pipeline_steps

                                pipeline_steps.finalize(
                                    {"run_id": "run", "pipeline": "warlog"},
                                    context,
                                )

        return classify, finalize

    def test_historical_run_finalizes_request(self):
        classify, finalize = self.finalize()

        classify.assert_called_once()
        finalize.assert_called_once_with("run", "recovered", "2026-09")

    def test_ordinary_run_does_not_touch_requests(self):
        classify, finalize = self.finalize(historical=False)

        classify.assert_not_called()
        finalize.assert_not_called()


if __name__ == "__main__":
    unittest.main()
