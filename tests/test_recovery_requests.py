import unittest
from unittest.mock import patch

from scripts.tracking import recovery_requests


class TestRegistrationSql(unittest.TestCase):
    def test_registration_is_idempotent_merge(self):
        sql = recovery_requests.registration_sql("#AAA", "2026-09")

        self.assertIn("MERGE INTO", sql)
        self.assertIn("ON t.clan_tag = src.clan_tag", sql)
        self.assertIn("WHEN MATCHED THEN DO NOTHING", sql)
        self.assertIn("WHEN NOT MATCHED THEN INSERT", sql)
        self.assertIn("chw-AAA", sql)
        self.assertIn("'#AAA'", sql)

    def test_months_to_is_optional(self):
        sql = recovery_requests.registration_sql("#AAA", "2026-09", months_to="2026-11")

        self.assertIn("'2026-11' AS months_to", sql)


class TestClaimRequests(unittest.TestCase):
    def test_claim_requests_returns_create_and_update(self):
        create_sql, update_sql = recovery_requests.claim_requests(limit=5)

        self.assertIn("CREATE OR REPLACE TEMPORARY TABLE claimed_requests", create_sql)
        self.assertIn("LIMIT 5", create_sql)
        self.assertIn("UPDATE", update_sql)
        self.assertIn("AND request_status = 'QUEUED'", update_sql)

    def test_claim_requests_default_limit_is_five(self):
        create_sql, _ = recovery_requests.claim_requests()

        self.assertIn("LIMIT 5", create_sql)


class TestStatusTransitions(unittest.TestCase):
    def test_complete_request(self):
        sql = recovery_requests.complete_request("chw-AAA", "recovered", last_recovered_month="2026-10")

        self.assertIn("request_status = 'DONE'", sql)
        self.assertIn("recovery_status = 'recovered'", sql)
        self.assertIn("'2026-10'", sql)

    def test_expire_request(self):
        sql = recovery_requests.expire_request("chw-AAA", error_code="budget_exhausted",
                                                error_message="Presupuesto agotado")

        self.assertIn("request_status = 'EXPIRED'", sql)
        self.assertIn("'budget_exhausted'", sql)
        self.assertIn("'Presupuesto agotado'", sql)


if __name__ == "__main__":
    unittest.main()


class TestRegisterRequests(unittest.TestCase):
    def test_register_requests_deduplicates_tags(self):
        with patch("scripts.tracking.recovery_requests.register_request") as register:
            recovery_requests.register_requests(["#AAA", "#BBB", "#AAA"])

        self.assertEqual(register.call_count, 2)


class TestReleaseExpiredRequests(unittest.TestCase):
    def test_release_expired_requests_sql(self):
        sql = recovery_requests.release_expired_requests()

        self.assertIn("request_status = 'QUEUED'", sql)
        self.assertIn("claim_expires_at < current_timestamp()", sql)
        self.assertIn("claim_expires_at = null", sql)


class TestReopenRequest(unittest.TestCase):
    def test_reopen_request_sql(self):
        sql = recovery_requests.reopen_request_sql("#AAA")

        self.assertIn("request_status = 'QUEUED'", sql)
        self.assertIn("AND request_status IN ('DONE', 'EXPIRED')", sql)
        self.assertIn("'#AAA'", sql)
