import unittest

from unittest.mock import patch

from scripts.orchestration.pipeline_state import create_run


MODULE = "scripts.orchestration.pipeline_state"


class TestPipelineSQL(unittest.TestCase):

    def test_create_run_uses_insert_select(self):
        with patch(
            f"{MODULE}.pending_runs",
            return_value=[],
        ):
            with patch(
                f"{MODULE}.execute_sql",
                return_value=[["1"]],
            ) as sql:

                create_run(
                    "warlog",
                    "runs/example/captures",
                    ["2026-11"],
                )

        statement = sql.call_args.args[0].lower()

        self.assertIn("insert into", statement)
        self.assertIn("select", statement)
        self.assertNotIn("values (", statement)


if __name__ == "__main__":
    unittest.main()
