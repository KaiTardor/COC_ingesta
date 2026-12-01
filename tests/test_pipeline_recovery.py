import unittest

from unittest.mock import patch

from scripts.orchestration.recuperar_pipeline import (
    bronze_verified,
    recover_batch,
)


MODULE = "scripts.orchestration.recuperar_pipeline"


class TestPipelineRecovery(unittest.TestCase):

    def setUp(self):
        self.manifest = {
            "season": "2026-11",
            "batch": "lote_905",
            "kind": "normales",
            "files": {
                "guerras_normales.ndjson": {
                    "sha256": "abc",
                    "rows": 19,
                },
                "normal_war_coverage.ndjson": {
                    "sha256": "def",
                    "rows": 5,
                },
            },
        }

        self.rows = [
            [
                "guerras_normales.ndjson",
                "abc",
                "19",
                "19",
                "LOADED",
                "normales",
            ],
            [
                "normal_war_coverage.ndjson",
                "def",
                "5",
                "5",
                "LOADED",
                "normales",
            ],
        ]

    def test_complete_bronze(self):
        with patch(
            f"{MODULE}.execute_sql",
            return_value=self.rows,
        ):
            self.assertTrue(
                bronze_verified(self.manifest)
            )

    def test_missing_file(self):
        with patch(
            f"{MODULE}.execute_sql",
            return_value=self.rows[:1],
        ):
            self.assertFalse(
                bronze_verified(self.manifest)
            )

    def test_wrong_hash(self):
        self.rows[0][1] = "incorrecto"

        with patch(
            f"{MODULE}.execute_sql",
            return_value=self.rows,
        ):
            with self.assertRaises(RuntimeError):
                bronze_verified(self.manifest)

    def test_wrong_loaded_rows(self):
        self.rows[0][3] = "18"

        with patch(
            f"{MODULE}.execute_sql",
            return_value=self.rows,
        ):
            self.assertFalse(
                bronze_verified(self.manifest)
            )

    def test_failed_load(self):
        self.rows[0][4] = "FAILED"

        with patch(
            f"{MODULE}.execute_sql",
            return_value=self.rows,
        ):
            self.assertFalse(
                bronze_verified(self.manifest)
            )

    def test_duplicate_file(self):
        with patch(
            f"{MODULE}.execute_sql",
            return_value=[self.rows[0]] * 2,
        ):
            with self.assertRaises(RuntimeError):
                bronze_verified(self.manifest)

    def test_completed_batch_is_skipped(self):
        record = {
            "season": "2026-11",
            "batch": "lote_905",
            "stage": "BRONZE_LOADED",
        }

        with patch(f"{MODULE}.execute_bronze") as job:
            with patch(f"{MODULE}.upload_batch") as upload:
                recover_batch(record)

        job.assert_not_called()
        upload.assert_not_called()


if __name__ == "__main__":
    unittest.main()
