import json
import tempfile
import unittest
from pathlib import Path

from scripts.export.exportar_warlog_incremental import read_captures


def write_manifest(root, month, tags):
    (root / "manifest.json").write_text(json.dumps({"month": month, "clan_tags": tags}))


def write_capture(root, tag, status="ok"):
    month = "2026-09"
    coverage = {
        "clan_tag": tag,
        "month": month,
        "status": status,
        "error_reason": None,
        "wars": 0,
        "oldest_log_day": None,
        "newest_log_day": None,
        "history_reaches_month_start": False,
    }
    capture = {"coverage": coverage, "records": [], "fetched_at_utc": "2026-09-01T00:00:00+00:00"}
    root.joinpath("clanes").mkdir(exist_ok=True)
    root.joinpath("intentos").mkdir(exist_ok=True)
    (root / "clanes" / f"{tag[1:]}.json").write_text(json.dumps(capture))
    (root / "intentos" / f"{tag[1:]}.json").write_text(json.dumps(capture))


class TestReadCapturesTags(unittest.TestCase):
    def test_partial_manifest_can_be_read_for_selected_tags(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            write_manifest(root, "2026-09", ["#AAA", "#BBB"])
            write_capture(root, "#AAA")

            wars, coverage = read_captures(root, "2026-09", ["#AAA"])

            self.assertEqual(wars, {})
            self.assertEqual([row["clan_tag"] for row in coverage], ["#AAA"])

            with self.assertRaises(ValueError):
                read_captures(root, "2026-09", ["#BBB"])


if __name__ == "__main__":
    unittest.main()
