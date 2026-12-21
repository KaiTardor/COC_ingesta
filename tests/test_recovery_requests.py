import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts.tracking import recovery_requests


class TestRegistrationSql(unittest.TestCase):
    def test_registration_is_idempotent_merge(self):
        sql = recovery_requests.registration_sql("#AAA", "2026-09")

        self.assertIn("MERGE INTO", sql)
        self.assertIn("ON t.clan_tag = src.clan_tag", sql)
        # Databricks no admite WHEN MATCHED THEN DO NOTHING.
        self.assertIn("WHEN MATCHED THEN UPDATE SET t.updated_at = t.updated_at", sql)
        self.assertIn("WHEN NOT MATCHED THEN INSERT", sql)
        self.assertIn("chw-AAA", sql)
        self.assertIn("'#AAA'", sql)

    def test_months_to_is_optional(self):
        sql = recovery_requests.registration_sql("#AAA", "2026-09", months_to="2026-11")

        self.assertIn("'2026-11' AS months_to", sql)

    def test_cwl_registration_keeps_one_row_per_clan_and_kind(self):
        sql = recovery_requests.registration_sql("#AAA", "2026-09", kind="cwl")

        self.assertIn("ccwl-AAA", sql)
        self.assertIn("'cwl' AS kind", sql)
        self.assertIn("coalesce(t.kind, 'warlog') = src.kind", sql)
        self.assertIn("clan_tag, kind, request_status", sql)

    def test_unknown_kind_is_rejected(self):
        with self.assertRaises(ValueError):
            recovery_requests.registration_sql("#AAA", "2026-09", kind="other")


class TestClaimSql(unittest.TestCase):
    def test_claim_is_guarded_and_bounded(self):
        sql = recovery_requests.claim_sql(5, "run-1", "2026-12-21T00:00:00+00:00")

        self.assertIn("LIMIT 5", sql)
        self.assertIn("AND request_status = 'QUEUED'", sql)
        self.assertIn("request_status = 'RUNNING'", sql)
        self.assertIn("run_id = 'run-1'", sql)
        self.assertIn("coalesce(attempt_count, 0) + 1", sql)

    def test_claim_requests_returns_claimed_rows(self):
        rows = [["chw-AAA", "#AAA", "2026-09", None, "3000", "2", None]]

        with patch("scripts.common.databricks.execute_sql", side_effect=[[["1"]], rows]) as execute:
            claimed = recovery_requests.claim_requests(
                limit=1, run_id="run-1", claim_expires_at="2026-12-21T00:00:00+00:00"
            )

        self.assertEqual(execute.call_count, 2)
        self.assertEqual(claimed, [{
            "request_id": "chw-AAA",
            "clan_tag": "#AAA",
            "months_from": "2026-09",
            "months_to": None,
            "max_requests": "3000",
            "max_429_retries": "2",
            "last_recovered_month": None,
        }])

    def test_claim_requires_owner_and_expiry(self):
        with self.assertRaises(ValueError):
            recovery_requests.claim_requests(limit=1)

    def test_claim_filters_by_kind(self):
        sql = recovery_requests.claim_sql(5, "run-1", "2026-12-21T00:00:00+00:00", kind="cwl")

        self.assertIn("coalesce(kind, 'warlog') = 'cwl'", sql)


class TestReleaseExpiredRequests(unittest.TestCase):
    def test_release_expired_requests_sql(self):
        sql = recovery_requests.release_expired_requests_sql()

        self.assertIn("claim_expires_at < current_timestamp()", sql)
        self.assertIn("claim_expires_at = null", sql)
        self.assertIn("THEN 'EXPIRED'", sql)
        self.assertIn("ELSE 'QUEUED'", sql)

    def test_release_executes_sql(self):
        with patch("scripts.common.databricks.execute_sql") as execute:
            recovery_requests.release_expired_requests()

        sql = execute.call_args[0][0]
        self.assertIn("request_status = 'RUNNING'", sql)


class TestFinalizeRunRequest(unittest.TestCase):
    def finalize(self, recovery_status, attempts, last_month=None):
        rows = [["chw-AAA", str(attempts)]]

        with patch("scripts.common.databricks.execute_sql", side_effect=[rows, [["1"]]]) as execute:
            status = recovery_requests.finalize_run_request(
                "run-1", recovery_status, last_month
            )

        return status, execute.call_args_list[1][0][0]

    def test_recovered_is_done(self):
        status, sql = self.finalize("recovered", attempts=1, last_month="2026-11")

        self.assertEqual(status, "DONE")
        self.assertIn("request_status = 'DONE'", sql)
        self.assertIn("'2026-11'", sql)

    def test_partial_returns_to_queue(self):
        status, sql = self.finalize("partial", attempts=1)

        self.assertEqual(status, "QUEUED")
        # Sin mes nuevo se conserva el checkpoint anterior.
        self.assertIn("last_recovered_month = last_recovered_month", sql)

    def test_partial_at_attempt_cap_expires(self):
        status, _ = self.finalize(
            "temporary_failure",
            attempts=recovery_requests.MAX_REQUEST_ATTEMPTS,
        )

        self.assertEqual(status, "EXPIRED")


class TestClassifyCaptures(unittest.TestCase):
    def classify(self, payloads, months=("2026-09",), present=None):
        with TemporaryDirectory() as directory:
            root = Path(directory)

            for month in (months if present is None else present):
                (root / month).mkdir()
                (root / month / "manifest.json").write_text("{}")

            with patch("scripts.common.files.read_json",
                       return_value={"clan_tags": ["#AAA"]}):
                with patch("scripts.export.exportar_warlog_incremental.read_captures",
                           return_value=([], [{"payload": payload} for payload in payloads])):
                    return recovery_requests.classify_captures(
                        root, list(months), "#AAA"
                    )

    def test_recovered_needs_reaching_month_start(self):
        status, last = self.classify([
            {"status": "ok", "history_reaches_month_start": True},
        ])
        self.assertEqual((status, last), ("recovered", "2026-09"))

    def test_without_month_start_is_partial(self):
        status, last = self.classify([
            {"status": "ok", "history_reaches_month_start": False},
        ])
        self.assertEqual((status, last), ("partial", None))

    def test_rate_limit_is_temporary_failure(self):
        status, _ = self.classify([
            {"status": "http_429", "history_reaches_month_start": False},
        ])
        self.assertEqual(status, "temporary_failure")

    def test_private_warlog_is_inaccessible(self):
        status, _ = self.classify([
            {"status": "http_403", "history_reaches_month_start": False},
        ])
        self.assertEqual(status, "inaccessible")

    def test_missing_month_is_partial(self):
        status, _ = self.classify([
            {"status": "ok", "history_reaches_month_start": True},
        ], months=("2026-09", "2026-10"), present=("2026-09",))
        self.assertEqual(status, "partial")


class TestRegisterRequests(unittest.TestCase):
    def test_register_requests_deduplicates_tags(self):
        with patch("scripts.tracking.recovery_requests.register_request") as register:
            recovery_requests.register_requests(["#AAA", "#BBB", "#AAA"])

        self.assertEqual(register.call_count, 2)


class TestReopenRequest(unittest.TestCase):
    def test_reopen_request_sql(self):
        sql = recovery_requests.reopen_request_sql("#AAA")

        self.assertIn("request_status = 'QUEUED'", sql)
        self.assertIn("AND request_status IN ('DONE', 'EXPIRED')", sql)
        self.assertIn("'#AAA'", sql)


if __name__ == "__main__":
    unittest.main()


class TestDefaultMonthWindow(unittest.TestCase):
    def test_window_is_bounded_and_ends_at_last_closed_month(self):
        from datetime import datetime, timezone

        now = datetime(2026, 12, 18, tzinfo=timezone.utc)

        self.assertEqual(
            recovery_requests.default_month_window(now, lookback=3),
            ("2026-09", "2026-11"),
        )

    def test_cwl_default_window_includes_the_current_month(self):
        from datetime import datetime, timezone

        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        self.assertEqual(
            recovery_requests.default_month_window(now=now, lookback=3),
            ("2026-09", "2026-11"),
        )
        self.assertEqual(
            recovery_requests.default_month_window(now=now, lookback=3, kind="cwl"),
            ("2026-10", "2026-12"),
        )

    def test_register_requests_uses_default_window(self):
        with patch("scripts.tracking.recovery_requests.register_request") as register:
            with patch("scripts.tracking.recovery_requests.default_month_window",
                       return_value=("2026-09", "2026-11")):
                recovery_requests.register_requests(["#AAA"])

        self.assertEqual(register.call_args.args[0], "#AAA")
        self.assertEqual(register.call_args.args[1], "2026-09")
        self.assertEqual(register.call_args.kwargs["months_to"], "2026-11")


class TestConfigurableWindow(unittest.TestCase):
    def test_env_overrides_lookback(self):
        with patch.dict("os.environ", {"COC_RECOVERY_LOOKBACK_MONTHS": "6"}):
            self.assertEqual(recovery_requests.recovery_lookback_months(), 6)

    def test_invalid_env_falls_back(self):
        for value in ("0", "99", "abc"):
            with self.subTest(value=value), patch.dict(
                "os.environ", {"COC_RECOVERY_LOOKBACK_MONTHS": value}
            ):
                self.assertEqual(
                    recovery_requests.recovery_lookback_months(),
                    recovery_requests.RECOVERY_LOOKBACK_MONTHS,
                )

    def test_window_uses_env_lookback(self):
        from datetime import datetime, timezone

        with patch.dict("os.environ", {"COC_RECOVERY_LOOKBACK_MONTHS": "2"}):
            self.assertEqual(
                recovery_requests.default_month_window(
                    datetime(2026, 12, 18, tzinfo=timezone.utc)
                ),
                ("2026-10", "2026-11"),
            )


class TestPublicProjection(unittest.TestCase):
    def test_public_sql_hides_operational_details(self):
        sql = recovery_requests.public_status_sql()

        for private in ("run_id", "attempt_count", "last_error", "claim_expires_at",
                        "max_requests"):
            self.assertNotIn(private, sql)

        for public in recovery_requests.PUBLIC_COLUMNS:
            self.assertIn(public, sql)


class TestReconciliation(unittest.TestCase):
    def test_reconcile_registers_missing_requests(self):
        with patch("scripts.common.databricks.execute_sql",
                   return_value=[["#AAA"], ["#BBB"]]) as execute:
            with patch("scripts.tracking.recovery_requests.register_requests") as register:
                count = recovery_requests.reconcile_requests()

        self.assertEqual(count, 2)
        register.assert_called_once_with(["#AAA", "#BBB"])

    def test_reconcile_sql_is_bounded(self):
        sql = recovery_requests.pending_reconciliations_sql(days=7, limit=20)

        self.assertIn("INTERVAL 7 DAYS", sql)
        self.assertIn("LIMIT 20", sql)
        self.assertIn("NOT EXISTS", sql)
