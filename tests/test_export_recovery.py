import json
import unittest

from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch

from scripts.tracking import export_recovery


class TestPublicExport(unittest.TestCase):
    def test_document_only_contains_public_fields(self):
        row = ["#AAA", "partial", "2026-09", "2026-11", "2026-10", "2026-12-01 00:00:00"]

        with patch("scripts.tracking.export_recovery.execute_sql", return_value=[row]):
            document = export_recovery.build_document()

        self.assertEqual(document["rows"], [
            dict(zip(export_recovery.PUBLIC_COLUMNS, row))
        ])
        text = json.dumps(document)

        for private in ("run_id", "attempt", "error", "claim", "max_requests"):
            self.assertNotIn(private, text)

    def test_document_distinguishes_recent_window_from_full_history(self):
        with patch("scripts.tracking.export_recovery.execute_sql", return_value=[]):
            document = export_recovery.build_document()

        self.assertIn("histórico completo", document["note"])
        self.assertGreaterEqual(document["lookback_months"], 1)

    def test_main_writes_json(self):
        row = ["#AAA", "recovered", "2026-09", "2026-11", "2026-11", "2026-12-01 00:00:00"]

        with TemporaryDirectory() as directory:
            out = Path(directory) / "nested" / "recovery.json"

            with patch("scripts.tracking.export_recovery.execute_sql", return_value=[row]):
                with patch("sys.argv", ["export_recovery", "--out", str(out)]):
                    export_recovery.main()

            document = json.loads(out.read_text(encoding="utf-8"))

        self.assertEqual(document["rows"][0]["clan_tag"], "#AAA")


if __name__ == "__main__":
    unittest.main()
