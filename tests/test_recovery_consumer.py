import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import URLError

from unittest.mock import Mock, call, patch

from scripts.common.api import RequestUsage, RequestBudgetExceeded, _request_usage
from scripts.common.calendar import utc_now
from scripts.orchestration import normal_wars_daily, pipeline_steps, warlog_historical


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
        with patch("scripts.tracking.recovery_requests.reconcile_orphaned_settled_requests"):
          with patch("scripts.tracking.recovery_requests.release_expired_requests"):
            with patch("scripts.tracking.recovery_requests.claim_requests",
                       return_value=[row] if row else []):
                with patch("scripts.tracking.recovery_requests.finalize_batch_requests",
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
            with patch("scripts.tracking.recovery_requests.reconcile_orphaned_settled_requests"):
              with patch("scripts.tracking.recovery_requests.release_expired_requests"):
                with patch("scripts.tracking.recovery_requests.claim_requests",
                           return_value=[ROW]):
                    with patch("scripts.tracking.recovery_requests.finalize_batch_requests") as finalize:
                        with patch.object(warlog_historical.normal_wars_daily,
                                          "start_cycle",
                                          side_effect=RuntimeError("boom")):
                            with self.assertRaises(RuntimeError):
                                warlog_historical.start_recovery_request()

        finalize.assert_called_once()


class TestRecoveryBatch(unittest.TestCase):
    def context(self, count, budget=3000):
        requests = [
            dict(ROW, request_id=f"chw-{i}", clan_tag=f"#{i}", months=["2026-09"])
            for i in range(count)
        ]
        return {
            "run_id": "batch",
            "capture_root": "captures",
            "created_at": utc_now().isoformat(),
            "api_usage": RequestUsage(limit=budget).as_dict(),
            "recovery_requests": requests,
            "recovery_attempted": [],
        }

    def test_one_run_for_one_ten_and_twenty_clans(self):
        for count in (1, 10, 20):
            with self.subTest(count=count):
                requests = self.context(count)["recovery_requests"]
                requests[-1]["last_recovered_month"] = "2026-09"
                with patch("scripts.tracking.recovery_requests.reconcile_orphaned_settled_requests"), \
                        patch("scripts.tracking.recovery_requests.release_expired_requests"), \
                        patch("scripts.tracking.recovery_requests.claim_requests", return_value=requests) as claim, \
                        patch.object(warlog_historical, "current_month", return_value="2026-12"), \
                        patch.object(normal_wars_daily, "start_cycle") as start:
                    warlog_historical.start_recovery_request(max_clans=count)
                self.assertEqual(claim.call_args.kwargs["limit"], count)
                self.assertFalse(claim.call_args.kwargs["charge_attempt"])
                start.assert_called_once()
                self.assertEqual(len(start.call_args.args[1]), count)
                self.assertEqual(start.call_args.kwargs["recovery_requests"][-1]["months"], ["2026-10"])

    def test_budget_and_independent_results_with_deferred_requests(self):
        context = self.context(10, budget=3)

        def collect(_root, _months, tags, _token):
            usage = _request_usage.get()
            usage.check()
            usage.requests += 1

        with TemporaryDirectory() as root, \
                patch.object(normal_wars_daily, "get_token"), \
                patch.object(normal_wars_daily, "save_context"), \
                patch.object(normal_wars_daily, "collect_automatic", side_effect=collect), \
                patch("scripts.tracking.recovery_requests.classify_captures",
                      side_effect=[("recovered", "2026-09"), ("temporary_failure", None), ("inaccessible", None)]), \
                patch("scripts.tracking.recovery_requests.finalize_batch_requests") as settle:
            normal_wars_daily.extract_recovery_batch(context, Path(root))
            warlog_historical.finalize_recovery_batch(context)
        self.assertEqual(context["api_usage"]["requests"], 3)
        self.assertEqual(settle.call_args.args, ("batch", [
            ("chw-0", "recovered", "2026-09", True),
            ("chw-1", "temporary_failure", None, True),
            ("chw-2", "inaccessible", None, True),
            *((f"chw-{i}", "pending", None, False) for i in range(3, 10)),
        ]))

    def test_extracts_and_classifies_each_clan_in_batches_of_one_ten_and_twenty(self):
        for count in (1, 10, 20):
            context = self.context(count)

            def pages(tag, _token):
                _request_usage.get().requests += 1
                if tag == "#1":
                    raise URLError("temporary outage")
                yield {"endTime": "20260901T000000.000Z"}

            with self.subTest(count=count), TemporaryDirectory() as root, \
                    patch.object(normal_wars_daily, "get_token"), \
                    patch.object(normal_wars_daily, "save_context"), \
                    patch("scripts.extraction.buscar_guerras_normales.warlog", side_effect=pages), \
                    patch("scripts.orchestration.run_context.resolve_data_path", return_value=Path(root)), \
                    patch("scripts.tracking.recovery_requests.finalize_batch_requests") as settle:
                self.assertEqual(normal_wars_daily.extract_recovery_batch(context, Path(root)), count)
                warlog_historical.finalize_recovery_batch(context)
            self.assertEqual(context["api_usage"]["requests"], count)
            self.assertEqual(settle.call_args.args[1], [
                (f"chw-{i}", "temporary_failure", None, True) if i == 1
                else (f"chw-{i}", "recovered", "2026-09", True)
                for i in range(count)
            ])

    def test_interruption_does_not_spend_reserved_budget_twice(self):
        context = self.context(20, budget=3)
        checkpoints = []
        with TemporaryDirectory() as root, \
                patch.object(normal_wars_daily, "get_token"), \
                patch.object(normal_wars_daily, "save_context",
                             side_effect=lambda state: checkpoints.append(deepcopy(state))), \
                patch.object(normal_wars_daily, "collect_automatic", side_effect=InterruptedError) as collect:
            with self.assertRaises(InterruptedError):
                normal_wars_daily.extract_recovery_batch(context, Path(root))
            self.assertEqual(normal_wars_daily.extract_recovery_batch(checkpoints[-1], Path(root)), 1)
            collect.assert_called_once()
        with self.assertRaises(RequestBudgetExceeded):
            RequestUsage.from_dict(checkpoints[-1]["api_usage"]).check()

    def test_batch_stops_after_shared_429_limit(self):
        context = self.context(10)

        def rate_limited(*_):
            usage = _request_usage.get()
            usage.requests = 3
            usage.retries_429 = 3

        with TemporaryDirectory() as root, \
                patch.object(normal_wars_daily, "get_token"), \
                patch.object(normal_wars_daily, "save_context"), \
                patch.object(normal_wars_daily, "collect_automatic", side_effect=rate_limited) as collect:
            self.assertEqual(normal_wars_daily.extract_recovery_batch(context, Path(root)), 1)
            collect.assert_called_once()
        self.assertEqual(context["api_usage"]["requests"], 3)


class TestSettlementRollback(unittest.TestCase):
    def context(self, count=3):
        return {
            "run_id": "batch",
            "capture_root": "root",
            "recovery_requests": [dict(ROW, request_id=f"chw-{i}", clan_tag=f"#{i}", months=["2026-09"])
                                  for i in range(count)],
            "recovery_attempted": [f"#{i}" for i in range(count)],
        }

    def settle(self, context):
        with patch("scripts.tracking.recovery_requests.classify_captures",
                   return_value=("recovered", "2026-09")), \
                patch("scripts.tracking.recovery_requests.finalize_batch_requests"), \
                patch.object(warlog_historical, "save_context"):
            self.assertTrue(warlog_historical.settle_recovery(context))

    def test_failure_during_dbt_or_before_the_gold_export_reopens_every_request(self):
        context = self.context()
        self.settle(context)
        with patch("scripts.tracking.recovery_requests.reopen_settled_requests") as reopen, \
                patch.object(warlog_historical, "save_context"):
            self.assertTrue(warlog_historical.reopen_recovery(context))
            self.assertFalse(warlog_historical.reopen_recovery(context))
        reopen.assert_called_once_with(["chw-0", "chw-1", "chw-2"])
        self.assertFalse(context["recovery_settled"])

    def test_resume_after_reopen_settles_again_idempotently(self):
        context = self.context(1)
        self.settle(context)
        with patch("scripts.tracking.recovery_requests.reopen_settled_requests"), \
                patch.object(warlog_historical, "save_context"):
            warlog_historical.reopen_recovery(context)
        with patch("scripts.tracking.recovery_requests.classify_captures",
                   return_value=("recovered", "2026-09")), \
                patch("scripts.tracking.recovery_requests.finalize_batch_requests") as settle, \
                patch.object(warlog_historical, "save_context"):
            self.assertTrue(warlog_historical.settle_recovery(context))
            self.assertFalse(warlog_historical.settle_recovery(context))
        settle.assert_called_once()

    def test_interruption_before_the_settlement_keeps_requests_claimed(self):
        context = self.context()
        with patch("scripts.tracking.recovery_requests.reopen_settled_requests") as reopen, \
                patch.object(warlog_historical, "save_context") as save:
            self.assertFalse(warlog_historical.reopen_recovery(context))
        reopen.assert_not_called()
        save.assert_not_called()

    def test_reopen_sql_preserves_attempts_and_only_touches_done_requests(self):
        from scripts.tracking import recovery_requests

        sql = recovery_requests.reopen_settled_requests_sql(["chw-0", "chw-1"])
        self.assertIn("request_status = 'DONE'", sql)
        self.assertIn("coalesce(attempt_count, 0)", sql)
        self.assertNotIn("attempt_count = 0", sql)
        self.assertIn("'QUEUED'", sql)
        self.assertIn("'EXPIRED'", sql)
        self.assertIsNone(recovery_requests.reopen_settled_requests_sql([]))

    def test_abrupt_runner_kill_after_settlement_is_reconciled_on_next_execution(self):
        """Runner dies after DONE settlement, before dbt/export finishes.

        The next recovery start must reopen the orphaned DONE requests so
        they do not claim data that was never exported to Gold.
        """
        from scripts.tracking import recovery_requests

        context = self.context(2)
        # Settlement happened, then the runner was killed hard (no reopen).
        self.settle(context)
        self.assertTrue(context["recovery_settled"])
        self.assertEqual(
            context["recovery_settled_ids"],
            ["chw-0", "chw-1"],
        )

        sql = recovery_requests.reconcile_orphaned_settled_requests_sql(stale_hours=2)
        # Only definitively broken runs, or stale RUNNING runs.
        self.assertIn("request_status = 'DONE'", sql)
        self.assertIn("run_id IS NOT NULL", sql)
        self.assertIn("IN ('FAILED', 'EXPIRED')", sql)
        self.assertIn("status = 'RUNNING'", sql)
        self.assertIn("INTERVAL 2 HOURS", sql)
        self.assertIn("coalesce(attempt_count, 0)", sql)
        self.assertNotIn("attempt_count = 0", sql)
        # A successful run must never be reopened.
        self.assertNotIn("SUCCESS", sql)

        with patch("scripts.common.databricks.execute_sql") as execute:
            recovery_requests.reconcile_orphaned_settled_requests(stale_hours=2)
        execute.assert_called_once()
        executed = execute.call_args.args[0]
        self.assertIn("temporary_failure", executed)

    def test_finalize_batch_keeps_run_id_for_settled_done_requests(self):
        from scripts.tracking import recovery_requests

        captured = {}

        def fake_exec(sql):
            captured["sql"] = sql

        with patch("scripts.common.databricks.execute_sql", side_effect=fake_exec):
            recovery_requests.finalize_batch_requests("run-1", [("chw-0", "recovered", "2026-09", True)])

        sql = captured["sql"]
        # The settled DONE row must keep its run_id so an interrupted run can be reconciled.
        self.assertIn("WHEN s.recovery_status IN ('recovered', 'inaccessible', 'unavailable') THEN t.run_id", sql)
        # Only QUEUED retries release the run_id.
        self.assertIn("ELSE NULL", sql)

    def test_reconciliation_does_not_reopen_active_running_run(self):
        from scripts.tracking import recovery_requests

        sql = recovery_requests.reconcile_orphaned_settled_requests_sql(stale_hours=2)
        # Active RUNNING runs are excluded unless stale.
        self.assertIn("status = 'RUNNING'", sql)
        self.assertIn("updated_at < current_timestamp() - INTERVAL 2 HOURS", sql)
        # No blanket reopen of RUNNING runs.
        self.assertNotIn("status IN ('FAILED', 'EXPIRED', 'RUNNING')", sql)

    def test_next_recovery_start_reconciles_orphans_before_claiming(self):
        from scripts.orchestration import warlog_historical

        calls = []

        def fake_exec(sql):
            calls.append(sql)
            return []

        with patch("scripts.common.databricks.execute_sql", side_effect=fake_exec), \
                patch("scripts.tracking.recovery_requests.claim_requests", return_value=[]):
            result = warlog_historical.start_recovery_request(max_requests=10, max_clans=1)

        self.assertIsNone(result)
        # Reconcile runs before the claim query/claim.
        self.assertTrue(any("request_status = 'DONE'" in sql and "pipeline_runs" in sql for sql in calls))
        reconcile_idx = next(i for i, sql in enumerate(calls) if "pipeline_runs" in sql and "request_status = 'DONE'" in sql)
        release_idx = next(i for i, sql in enumerate(calls) if "claim_expires_at < current_timestamp()" in sql)
        self.assertLess(reconcile_idx, release_idx)


class TestSettleBeforeDbt(unittest.TestCase):
    def test_settles_once_after_bronze_and_before_the_gold_build(self):
        context = {"run_id": "batch", "recovery_requests": [dict(ROW, months=["2026-09", "2026-10"])],
                   "capture_root": "root", "recovery_attempted": [ROW["clan_tag"]]}
        with patch("scripts.tracking.recovery_requests.classify_captures",
                   return_value=("recovered", "2026-10")) as classify, \
                patch("scripts.tracking.recovery_requests.finalize_batch_requests") as settle, \
                patch.object(warlog_historical, "save_context") as save:
            self.assertTrue(warlog_historical.settle_recovery(context))
            self.assertFalse(warlog_historical.settle_recovery(context))
        classify.assert_called_once()
        settle.assert_called_once()
        save.assert_called_once()
        self.assertTrue(context["recovery_settled"])

    def test_ordinary_runs_are_not_touched(self):
        with patch("scripts.tracking.recovery_requests.finalize_batch_requests") as settle:
            self.assertFalse(warlog_historical.settle_recovery({"run_id": "ordinary"}))
        settle.assert_not_called()


class TestOrdinaryPreparePreemptsHistorical(unittest.TestCase):
    def test_batch_with_reserved_export_is_not_preempted(self):
        run = {"run_id": "batch", "pipeline": "warlog", "stage": "EXTRACTED",
               "deadline_at": "2026-01-01T00:00:00+00:00"}
        context = {"historical": True, "recovery_requests": [ROW],
                   "reserved_batches": ["2026-09/lote_001"]}
        with patch.object(pipeline_steps, "pending_runs", return_value=[run]), \
                patch.object(pipeline_steps, "load_context", return_value=context), \
                patch.object(pipeline_steps, "expire_run") as expire, \
                patch.object(pipeline_steps, "result") as result:
            pipeline_steps.prepare(args(mode="track", flow="warlog"))
        result.assert_called_once_with("batch", "prepare")
        expire.assert_not_called()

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
