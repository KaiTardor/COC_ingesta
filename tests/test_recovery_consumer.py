import unittest

from unittest.mock import Mock, call, patch

from scripts.orchestration import pipeline_steps, warlog_historical


ROW = {
    "request_id": "chw-AAA",
    "clan_tag": "#AAA",
    "months_from": "2026-09",
    "months_to": "2026-10",
    "max_requests": "3000",
    "max_429_retries": "2",
    "last_recovered_month": None,
}


def args(**overrides):
    values = {
        "max_requests": 3000,
        "max_429_retries": 2,
        "recovery_interval_hours": 0,
    }
    values.update(overrides)
    from types import SimpleNamespace
    return SimpleNamespace(**values)


class TestPrepareRecovery(unittest.TestCase):
    def prepare(self, runs, due=True, claim=None):
        result = Mock()

        with patch.object(warlog_historical, "pending_runs", return_value=runs):
            with patch("scripts.tracking.recovery_requests.reconcile_requests",
                       return_value=0):
                with patch("scripts.tracking.recovery_requests.recovery_due",
                           return_value=due):
                    with patch.object(warlog_historical, "start_recovery_request",
                                      return_value=claim) as start:
                        output = warlog_historical.prepare_recovery(args(), result)

        return output, result, start

    def test_pending_run_keeps_ordinary_priority(self):
        output, result, start = self.prepare(
            [{"run_id": "ordinary", "pipeline": "warlog"}]
        )

        result.assert_called_once_with("ordinary", "prepare")
        start.assert_not_called()

    def test_multiple_pending_runs_raise(self):
        with self.assertRaises(RuntimeError):
            self.prepare([{"run_id": "a"}, {"run_id": "b"}])

    def test_not_due_returns_no_work(self):
        output, result, start = self.prepare([], due=False)

        self.assertEqual(output["status"], "NO_WORK")
        start.assert_not_called()

    def test_nothing_claimed_returns_no_work(self):
        output, result, start = self.prepare([], claim=None)

        self.assertEqual(output["status"], "NO_WORK")
        result.assert_not_called()

    def test_claim_starts_one_bounded_run(self):
        output, result, start = self.prepare([], claim="run")

        result.assert_called_once_with("run", "prepare")
        start.assert_called_once()

    def test_reconciles_before_claiming(self):
        with patch.object(warlog_historical, "pending_runs", return_value=[]):
            with patch("scripts.tracking.recovery_requests.reconcile_requests",
                       return_value=2) as reconcile:
                with patch("scripts.tracking.recovery_requests.recovery_due",
                           return_value=False):
                    warlog_historical.prepare_recovery(args(), Mock())

        reconcile.assert_called_once()


class TestStartRecoveryRequest(unittest.TestCase):
    def run_request(self, row, start_cycle=None):
        with patch("scripts.tracking.recovery_requests.release_expired_requests"):
            with patch("scripts.tracking.recovery_requests.claim_requests",
                       return_value=[row] if row else []):
                with patch("scripts.tracking.recovery_requests.finalize_run_request",
                           return_value="QUEUED") as finalize:
                    with patch.object(warlog_historical.normal_wars_daily,
                                      "start_cycle",
                                      side_effect=start_cycle or (lambda *a, **k: "run")):
                        result = warlog_historical.start_recovery_request()

        return result, finalize

    def test_starts_bounded_historical_run(self):
        with patch("scripts.orchestration.warlog_historical.current_month",
                   return_value="2026-12"):
            result, _ = self.run_request(ROW)

        self.assertEqual(result, "run")

    def test_does_not_requery_recovered_months(self):
        row = dict(ROW, last_recovered_month="2026-09")
        start = Mock(return_value="run")

        with patch("scripts.orchestration.warlog_historical.current_month",
                   return_value="2026-12"):
            self.run_request(row, start_cycle=start)

        self.assertEqual(start.call_args[0][0], ["2026-10"])

    def test_no_claim_returns_none(self):
        self.assertEqual(self.run_request(None)[0], None)

    def test_failure_settles_request(self):
        with patch("scripts.orchestration.warlog_historical.current_month",
                   return_value="2026-12"):
            with self.assertRaises(RuntimeError):
                self.run_request(
                    ROW,
                    start_cycle=Mock(side_effect=RuntimeError("boom")),
                )

    def test_failure_does_not_leave_request_running(self):
        with patch("scripts.orchestration.warlog_historical.current_month",
                   return_value="2026-12"):
            with patch("scripts.tracking.recovery_requests.release_expired_requests"):
                with patch("scripts.tracking.recovery_requests.claim_requests",
                           return_value=[ROW]):
                    with patch("scripts.tracking.recovery_requests.finalize_run_request") as finalize:
                        with patch.object(warlog_historical.normal_wars_daily,
                                          "start_cycle",
                                          side_effect=RuntimeError("boom")):
                            with self.assertRaises(RuntimeError):
                                warlog_historical.start_recovery_request()

        finalize.assert_called_once()


class TestOrdinaryPreparePreemptsHistorical(unittest.TestCase):
    def test_historical_started_run_is_preempted_for_ordinary_ingestion(self):
        run = {
            "run_id": "hist-run",
            "pipeline": "warlog",
            "stage": "STARTED",
            "status": "RUNNING",
            "deadline_at": "2099-01-01T00:00:00+00:00",
            "run_attempts": 0,
        }

        with patch.object(pipeline_steps, "pending_runs", side_effect=[[run], []]):
            with patch.object(pipeline_steps, "load_context",
                              return_value={"historical": True}):
                with patch.object(pipeline_steps, "expire_run") as expire:
                    with patch("scripts.tracking.recovery_requests.finalize_run_request") as finalize:
                        with patch.object(pipeline_steps, "start_tracking_flow",
                                          return_value=None):
                            out = pipeline_steps.prepare(
                                type("Args", (), {
                                    "flow": "warlog", "mode": "track",
                                    "max_clans": 5, "historical_month": None,
                                    "execute": True,
                                })()
                            )

        expire.assert_called_once()
        finalize.assert_called_once()
        self.assertFalse(out["has_work"])


class TestFinalizeRecovery(unittest.TestCase):
    def finalize(self, historical=True, clans=("#AAA",), stage="DBT_BUILT"):
        context = {
            "historical": historical,
            "clans": list(clans),
            "seasons": ["2026-09"],
            "capture_root": "root",
        }
        order = []

        def classify(*_):
            order.append("classify")
            return "recovered", "2026-09"

        def finalize_request(*_):
            order.append("finalize_request")

        def advance(*_):
            order.append("advance")

        with patch.object(pipeline_steps, "advance_run", side_effect=advance):
            with patch.object(pipeline_steps, "sync_tracking"):
                with patch.object(pipeline_steps, "get_batches", return_value=[]):
                    with patch.object(pipeline_steps, "FLOWS") as flows:
                        flows.__getitem__.return_value.update_tracking = Mock()
                        with patch("scripts.tracking.recovery_requests.classify_captures",
                                   side_effect=classify) as classify_mock:
                            with patch("scripts.tracking.recovery_requests.finalize_run_request",
                                       side_effect=finalize_request) as finalize_mock:
                                pipeline_steps.finalize(
                                    {"run_id": "run", "pipeline": "warlog", "stage": stage},
                                    context,
                                )

        return classify_mock, finalize_mock, order

    def test_historical_run_finalizes_request(self):
        classify, finalize, _ = self.finalize()

        classify.assert_called_once()
        finalize.assert_called_once_with("run", "recovered", "2026-09")

    def test_request_finalized_only_after_the_run_completes(self):
        _, _, order = self.finalize()

        # La solicitud no puede darse por finalizada antes de COMPLETED.
        self.assertEqual(order, ["advance", "classify", "finalize_request"])

    def test_ordinary_run_does_not_touch_requests(self):
        classify, finalize, _ = self.finalize(historical=False)

        classify.assert_not_called()
        finalize.assert_not_called()


if __name__ == "__main__":
    unittest.main()
