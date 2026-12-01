import unittest

from pathlib import Path
from unittest.mock import patch

from scripts.tracking.actualizar_tracking import (
    read_multimonth_attempts,
    latest_attempts,
)


MODULE = "scripts.tracking.actualizar_tracking"


class TestTrackingMultimonth(unittest.TestCase):

    def setUp(self):
        self.november = {
            "clan_tag": "#AAA",
            "fetched_at_utc": "2026-12-01T10:00:00+00:00",
            "status": "ok",
            "war_state": None,
            "war_end_at": None,
        }

        self.december = dict(self.november)

    def test_same_clan_two_months(self):
        result = latest_attempts([
            self.november,
            self.december,
        ])

        self.assertEqual(len(result), 1)

    def test_latest_attempt_selected(self):
        self.december["fetched_at_utc"] = (
            "2026-12-02T10:00:00+00:00"
        )

        result = latest_attempts([
            self.december,
            self.november,
        ])

        self.assertEqual(result, [self.december])

    def test_different_clans_preserved(self):
        self.december["clan_tag"] = "#BBB"

        result = latest_attempts([
            self.november,
            self.december,
        ])

        self.assertEqual(len(result), 2)

    def test_read_two_seasons(self):
        with patch.object(
            Path, "is_dir", return_value=True
        ):
            with patch(
                f"{MODULE}.read_warlog_attempts",
                side_effect=[
                    [self.november],
                    [self.december],
                ],
            ) as reader:

                attempts = read_multimonth_attempts(
                    Path("data/wars/tracking"),
                    ["2026-11", "2026-12"],
                )

        self.assertEqual(reader.call_count, 2)
        self.assertEqual(len(attempts), 2)
        self.assertEqual(len(latest_attempts(attempts)), 1)

    def test_missing_season(self):
        with patch.object(
            Path, "is_dir", return_value=False
        ):
            attempts = read_multimonth_attempts(
                Path("data/wars/tracking"),
                ["2026-12"],
            )

        self.assertEqual(attempts, [])


if __name__ == "__main__":
    unittest.main()
