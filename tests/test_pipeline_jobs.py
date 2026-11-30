import unittest

from unittest.mock import patch

from scripts.orchestration.pipeline_state import job_token

from scripts.orchestration.pipeline_jobs import (
    execute_bronze,
    execute_dbt,
)


MODULE = "scripts.orchestration.pipeline_jobs"


class TestPipelineJobs(unittest.TestCase):

    def test_token_length(self):
        token = job_token(
            "bronze",
            "2026-12",
            "lote_001",
            1,
        )

        self.assertEqual(len(token), 64)

    def test_deterministic_token(self):
        args = (
            "bronze",
            "2026-12",
            "lote_001",
            1,
        )

        self.assertEqual(
            job_token(*args),
            job_token(*args),
        )

    def test_different_attempt(self):
        self.assertNotEqual(
            job_token("bronze", "2026-12", "lote_001", 1),
            job_token("bronze", "2026-12", "lote_001", 2),
        )

    def test_different_batch(self):
        self.assertNotEqual(
            job_token("bronze", "2026-12", "lote_001", 1),
            job_token("bronze", "2026-12", "lote_002", 1),
        )

    def test_recover_existing_bronze_run(self):
        with patch.multiple(
            MODULE,
            get_batch=lambda *_: {
                "stage": "UPLOADED",
                "bronze_run_id": "123",
            },
            prepare_bronze_attempt=lambda *_: 1,
        ):
            with patch(f"{MODULE}.submit_job") as submit:
                with patch(f"{MODULE}.wait_job") as wait:
                    result = execute_bronze(
                        "2026-12",
                        "lote_001",
                    )

        submit.assert_not_called()
        wait.assert_called_once()
        self.assertEqual(result, 123)

    def test_skip_completed_bronze(self):
        with patch(
            f"{MODULE}.get_batch",
            return_value={
                "stage": "BRONZE_LOADED",
                "bronze_run_id": "123",
            },
        ):
            with patch(f"{MODULE}.submit_job") as submit:
                result = execute_bronze(
                    "2026-12",
                    "lote_001",
                )

        submit.assert_not_called()
        self.assertEqual(result, "123")

    def test_skip_dbt_without_batches(self):
        with patch(
            f"{MODULE}.get_run",
            return_value={
                "stage": "BRONZE_LOADED",
                "dbt_run_id": None,
            },
        ):
            with patch(
                f"{MODULE}.get_batches",
                return_value=[],
            ):
                with patch(f"{MODULE}.submit_job") as submit:
                    result = execute_dbt("test-run")

        submit.assert_not_called()
        self.assertIsNone(result)

    def test_dbt_blocked_by_pending_bronze(self):
        with patch(
            f"{MODULE}.get_run",
            return_value={
                "stage": "BRONZE_LOADED",
            },
        ):
            with patch(
                f"{MODULE}.get_batches",
                return_value=[{"stage": "UPLOADED"}],
            ):
                with self.assertRaises(RuntimeError):
                    execute_dbt("test-run")


if __name__ == "__main__":
    unittest.main()
