import unittest

from scripts.orchestration.pipeline_state import (
    RUN_STAGES,
    BATCH_STAGES,
    literal,
    validate_season,
    validate_batch,
    validate_transition,
    require_one,
)


class TestPipelineState(unittest.TestCase):

    def test_valid_season(self):
        validate_season("2026-12")

    def test_invalid_season(self):
        with self.assertRaises(ValueError):
            validate_season("2026-13")

    def test_valid_batch(self):
        validate_batch("lote_905")

    def test_invalid_batch(self):
        with self.assertRaises(ValueError):
            validate_batch("../lote_905")

    def test_run_transition(self):
        validate_transition(
            "STARTED",
            "EXTRACTED",
            RUN_STAGES,
        )

    def test_batch_transition(self):
        validate_transition(
            "CLOSED",
            "UPLOADED",
            BATCH_STAGES,
        )

    def test_skip_stage(self):
        with self.assertRaises(ValueError):
            validate_transition(
                "CLOSED",
                "BRONZE_LOADED",
                BATCH_STAGES,
            )

    def test_backward_transition(self):
        with self.assertRaises(ValueError):
            validate_transition(
                "DBT_BUILT",
                "CLOSED",
                BATCH_STAGES,
            )

    def test_same_stage(self):
        validate_transition(
            "UPLOADED",
            "UPLOADED",
            BATCH_STAGES,
        )

    def test_sql_literal(self):
        value = "error ' de prueba"

        encoded = value.encode("utf-8").hex()

        self.assertEqual(
            literal(value),
            f"decode(unhex('{encoded}'), 'UTF-8')",
        )

    def test_affected_rows(self):
        require_one([["1"]])

    def test_unexpected_affected_rows(self):
        with self.assertRaises(RuntimeError):
            require_one([["0"]])


if __name__ == "__main__":
    unittest.main()
