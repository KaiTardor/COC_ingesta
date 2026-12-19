import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts.orchestration.normal_wars_daily import (
    clan_captured,
    extract_cycle,
    update_tracking,
)


MODULE = "scripts.orchestration.normal_wars_daily"


class TestNormalWarsDaily(unittest.TestCase):

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)

        self.root = Path(temp.name)

        self.tag = "#AAA"

        self.months = [
            "2026-11",
            "2026-12",
        ]

    def save_capture(self, month, timestamp):
        snapshot = {
            "coverage": {
                "clan_tag": self.tag,
                "month": month,
                "status": "ok",
                "wars": 0,
            },
            "fetched_at_utc": timestamp,
            "records": [],
        }

        for folder in ("clanes", "intentos"):
            directory = self.root / month / folder

            directory.mkdir(
                parents=True,
                exist_ok=True,
            )

            (directory / "AAA.json").write_text(
                json.dumps(snapshot),
                encoding="utf-8",
            )

    def test_missing_capture(self):
        self.assertFalse(
            clan_captured(
                self.root,
                self.months,
                self.tag,
            )
        )

    def test_incomplete_multimonth_capture(self):
        self.save_capture(
            "2026-11",
            "2026-12-01T10:00:00+00:00",
        )

        self.assertFalse(
            clan_captured(
                self.root,
                self.months,
                self.tag,
            )
        )

    def test_complete_multimonth_capture(self):
        for month in self.months:
            self.save_capture(
                month,
                "2026-12-01T10:00:00+00:00",
            )

        self.assertTrue(
            clan_captured(
                self.root,
                self.months,
                self.tag,
            )
        )

    def test_ordinary_extraction_collects_before_validating_capture(self):
        context = {"capture_root": "runs/example/captures", "seasons": self.months, "clans": [self.tag]}

        def collect(_root, months, _tags, _token):
            for month in months:
                self.save_capture(month, "2026-12-01T10:00:00+00:00")

        with patch(f"{MODULE}.resolve_data_path", return_value=self.root), \
                patch(f"{MODULE}.get_token", return_value="fixture"), \
                patch(f"{MODULE}.collect_automatic", side_effect=collect) as collector:
            self.assertEqual(extract_cycle(context), 1)

        collector.assert_called_once_with(self.root, self.months, [self.tag], "fixture")
        self.assertNotIn("api_usage", context)

    def test_inconsistent_capture_timestamps(self):
        self.save_capture(
            "2026-11",
            "2026-12-01T10:00:00+00:00",
        )

        self.save_capture(
            "2026-12",
            "2026-12-01T11:00:00+00:00",
        )

        self.assertFalse(
            clan_captured(
                self.root,
                self.months,
                self.tag,
            )
        )

    def test_missing_attempt(self):
        self.save_capture(
            "2026-11",
            "2026-12-01T10:00:00+00:00",
        )

        (
            self.root
            / "2026-11"
            / "intentos"
            / "AAA.json"
        ).unlink()

        self.assertFalse(
            clan_captured(
                self.root,
                ["2026-11"],
                self.tag,
            )
        )

    def test_empty_tracking_is_skipped(self):
        with patch(
            f"{MODULE}.subprocess.run"
        ) as process:

            update_tracking({
                "clans": [],
            })

        process.assert_not_called()

    def test_tracking_receives_both_seasons(self):
        context = {
            "clans": ["#AAA"],
            "seasons": self.months,
            "capture_root": "runs/example/captures",
        }

        with patch(
            f"{MODULE}.resolve_data_path",
            return_value=self.root,
        ):
            with patch(
                f"{MODULE}.subprocess.run"
            ) as process:

                update_tracking(context)

        process.assert_called_once()

        command = process.call_args.args[0]

        self.assertIn("2026-11", command)
        self.assertIn("2026-12", command)
        self.assertIn("--execute", command)


if __name__ == "__main__":
    unittest.main()
