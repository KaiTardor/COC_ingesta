import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts.buscar_guerras_normales import collect_to_root
from scripts.exportar_warlog_incremental import read_captures


class TestCoberturaWarlog(unittest.TestCase):

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.month = "2026-11"
        self.tag = "#AAA"

        self.success = {
            "month": self.month,
            "clan_tag": self.tag,
            "status": "ok",
            "wars": 0,
        }

        self.failure = {
            "month": self.month,
            "clan_tag": self.tag,
            "status": "http_403",
            "wars": 0,
        }

    def tearDown(self):
        self.temp.cleanup()

    def collect(self, summary, refresh=True):
        with patch(
            "scripts.buscar_guerras_normales.collect_clan",
            return_value=([], summary),
        ) as collector:

            with patch(
                "scripts.buscar_guerras_normales.print_progress"
            ):
                collect_to_root(
                    self.root,
                    Path("groups.ndjson"),
                    self.month,
                    [self.tag],
                    "test_token",
                    refresh,
                )

            return collector.call_count

    def read_snapshot(self, directory):
        path = self.root / directory / "AAA.json"

        return json.loads(
            path.read_text(encoding="utf-8")
        )

    def test_failed_refresh_preserves_success(self):
        self.collect(self.success)

        original = self.read_snapshot("clanes")

        self.collect(self.failure)

        preserved = self.read_snapshot("clanes")
        attempt = self.read_snapshot("intentos")

        self.assertEqual(preserved, original)

        self.assertEqual(
            attempt["coverage"]["status"],
            "http_403",
        )

    def test_export_uses_latest_attempt(self):
        self.collect(self.success)
        self.collect(self.failure)

        wars, coverage = read_captures(
            self.root,
            self.month,
        )

        self.assertEqual(len(wars), 0)
        self.assertEqual(len(coverage), 1)

        self.assertEqual(
            coverage[0]["payload"]["status"],
            "http_403",
        )

    def test_access_recovery(self):
        self.collect(self.success)
        self.collect(self.failure)
        self.collect(self.success)

        snapshot = self.read_snapshot("clanes")
        attempt = self.read_snapshot("intentos")

        self.assertEqual(
            snapshot["coverage"]["status"],
            "ok",
        )

        self.assertEqual(
            attempt["coverage"]["status"],
            "ok",
        )

        self.assertEqual(
            snapshot["fetched_at_utc"],
            attempt["fetched_at_utc"],
        )


if __name__ == "__main__":
    unittest.main()