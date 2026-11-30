import unittest

from unittest.mock import patch

from scripts.orchestration.pipeline_jobs import (
    execute_bronze,
)

from scripts.orchestration.pipeline_state import (
    retry_bronze_attempt,
)


JOBS = "scripts.orchestration.pipeline_jobs"
STATE = "scripts.orchestration.pipeline_state"
SDK = "scripts.common.databricks"


class TestPipelineRetries(unittest.TestCase):

    def setUp(self):
        self.record = {
            "stage": "UPLOADED",
            "bronze_attempt": "1",
            "bronze_run_id": "123",
        }

    def test_retry_confirmed_failure(self):
        with patch(f"{JOBS}.get_batch",
                   return_value=self.record):
            with patch(f"{JOBS}.prepare_bronze_attempt",
                       return_value=1):
                with patch(f"{JOBS}.get_job_run"):
                    with patch(f"{JOBS}.job_outcome",
                               return_value="FAILED"):
                        with patch(
                            f"{JOBS}.retry_bronze_attempt",
                            return_value=2,
                        ) as retry:
                            with patch(
                                f"{JOBS}.submit_job",
                                return_value=456,
                            ) as submit:
                                with patch(
                                    f"{JOBS}.save_bronze_run_id"
                                ):
                                    with patch(f"{JOBS}.wait_job"):
                                        result = execute_bronze(
                                            "2026-12",
                                            "lote_001",
                                            retry_failed=True,
                                        )

        retry.assert_called_once()
        submit.assert_called_once()
        self.assertEqual(result, 456)

    def test_pending_run_is_not_retried(self):
        with patch(f"{JOBS}.get_batch",
                   return_value=self.record):
            with patch(f"{JOBS}.prepare_bronze_attempt",
                       return_value=1):
                with patch(f"{JOBS}.get_job_run"):
                    with patch(f"{JOBS}.job_outcome",
                               return_value="PENDING"):
                        with patch(
                            f"{JOBS}.retry_bronze_attempt"
                        ) as retry:
                            with patch(
                                f"{JOBS}.submit_job"
                            ) as submit:
                                with patch(f"{JOBS}.wait_job"):
                                    result = execute_bronze(
                                        "2026-12",
                                        "lote_001",
                                        retry_failed=True,
                                    )

        retry.assert_not_called()
        submit.assert_not_called()
        self.assertEqual(result, 123)

    def test_attempt_limit(self):
        self.record["bronze_attempt"] = "3"

        with patch(f"{STATE}.get_batch",
                   return_value=self.record):
            with self.assertRaises(RuntimeError):
                retry_bronze_attempt(
                    "2026-12",
                    "lote_001",
                )

    def test_unknown_run_cannot_be_retried(self):
        self.record["bronze_run_id"] = None

        with patch(f"{STATE}.get_batch",
                   return_value=self.record):
            with self.assertRaises(RuntimeError):
                retry_bronze_attempt(
                    "2026-12",
                    "lote_001",
                )

    def test_successful_run_cannot_be_retried(self):
        with patch(f"{STATE}.get_batch",
                   return_value=self.record):
            with patch(f"{SDK}.get_job_run"):
                with patch(
                    f"{SDK}.job_outcome",
                    return_value="SUCCESS",
                ):
                    with patch(f"{STATE}.execute_sql") as sql:
                        with self.assertRaises(RuntimeError):
                            retry_bronze_attempt(
                                "2026-12",
                                "lote_001",
                            )

        sql.assert_not_called()


if __name__ == "__main__":
    unittest.main()
