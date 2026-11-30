import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.exportar_guerras_detalladas import exportar
from scripts.ingestar_lote import inventory


class TestExportacionLotes(unittest.TestCase):

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.base = Path(self.temp.name)

        self.root = self.base / "captures"
        self.export_root = self.base / "export"
        self.month = "2026-11"

        self.capture_dir = (
            self.root / self.month / "war_001"
        )

        self.capture_dir.mkdir(parents=True)

        self.record = {
            "season": self.month,
            "war_id": "test_war_001",
            "clan_tag": "#AAA",
            "opponent_tag": "#BBB",
            "queried_clan_tag": "#AAA",
            "end_time_utc": "2026-11-27T11:00:00+00:00",
            "fetched_at_utc": "2026-11-27T12:00:00+00:00",
            "war_state": "warEnded",
            "payload": {
                "state": "warEnded",
                "clan": {
                    "tag": "#AAA",
                    "stars": 10,
                    "members": [],
                },
                "opponent": {
                    "tag": "#BBB",
                    "stars": 8,
                    "members": [],
                },
            },
        }

        self.write_capture("capture_001.json")

    def tearDown(self):
        self.temp.cleanup()

    def write_capture(self, filename):
        path = self.capture_dir / filename

        path.write_text(
            json.dumps(self.record),
            encoding="utf-8",
        )

    def batch_path(self, batch):
        return self.export_root / self.month / batch

    def export_batch(self, batch):
        folder = self.batch_path(batch)

        exportar(
            self.root,
            self.month,
            folder,
            self.export_root,
        )

        return folder

    def close_batch(self, folder):
        manifest = inventory(
            folder,
            self.month,
            folder.name,
            "normal_details",
        )

        path = folder / "manifest_ingesta.json"

        path.write_text(
            json.dumps(manifest),
            encoding="utf-8",
        )

        return manifest

    def test_create_and_close_batch(self):
        folder = self.export_batch("lote_001")

        data = folder / "normal_war_details.ndjson"

        self.assertTrue(data.is_file())

        manifest = self.close_batch(folder)

        self.assertEqual(
            manifest["files"]
            ["normal_war_details.ndjson"]["rows"],
            1,
        )

        self.assertTrue(
            (folder / "manifest_ingesta.json").is_file()
        )

    def test_no_changes_after_export(self):
        folder = self.export_batch("lote_001")
        self.close_batch(folder)

        second = self.export_batch("lote_002")

        self.assertFalse(second.exists())

    def test_modified_capture(self):
        folder = self.export_batch("lote_001")
        self.close_batch(folder)

        self.record["fetched_at_utc"] = (
            "2026-11-27T15:00:00+00:00"
        )

        self.record["payload"]["clan"]["stars"] = 11

        self.write_capture("capture_002.json")

        second = self.export_batch("lote_002")

        data = second / "normal_war_details.ndjson"

        self.assertTrue(data.is_file())

        rows = [
            json.loads(line)
            for line in data.read_text(
                encoding="utf-8"
            ).splitlines()
        ]

        self.assertEqual(len(rows), 1)

        self.assertEqual(
            rows[0]["payload"]["clan"]["stars"],
            11,
        )

        self.close_batch(second)

        third = self.export_batch("lote_003")

        self.assertFalse(third.exists())

    def test_pending_batch(self):
        self.export_batch("lote_001")

        with self.assertRaises(ValueError):
            self.export_batch("lote_002")

    def test_modified_closed_batch(self):
        folder = self.export_batch("lote_001")
        self.close_batch(folder)

        data = folder / "normal_war_details.ndjson"

        with data.open("a", encoding="utf-8") as stream:
            stream.write("\n")

        with self.assertRaises(ValueError):
            self.export_batch("lote_002")


if __name__ == "__main__":
    unittest.main()