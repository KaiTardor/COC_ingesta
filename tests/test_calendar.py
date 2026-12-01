import unittest

from datetime import datetime

from scripts.common.calendar import (
    current_month,
    previous_month,
    months_to_process,
    war_month,
)


class TestCalendar(unittest.TestCase):

    def test_current_month(self):
        now = datetime.fromisoformat(
            "2026-11-30T12:00:00+00:00"
        )

        self.assertEqual(
            current_month(now),
            "2026-11",
        )

    def test_previous_month(self):
        now = datetime.fromisoformat(
            "2026-12-01T12:00:00+00:00"
        )

        self.assertEqual(
            previous_month(now),
            "2026-11",
        )

    def test_year_transition(self):
        now = datetime.fromisoformat(
            "2027-01-01T00:00:00+00:00"
        )

        self.assertEqual(
            months_to_process(now),
            ["2026-12", "2027-01"],
        )

    def test_month_transition(self):
        now = datetime.fromisoformat(
            "2026-12-01T00:00:00+00:00"
        )

        self.assertEqual(
            months_to_process(now),
            ["2026-11", "2026-12"],
        )

    def test_last_grace_day(self):
        now = datetime.fromisoformat(
            "2026-12-07T23:59:59+00:00"
        )

        self.assertEqual(
            months_to_process(now),
            ["2026-11", "2026-12"],
        )

    def test_after_grace_period(self):
        now = datetime.fromisoformat(
            "2026-12-08T00:00:00+00:00"
        )

        self.assertEqual(
            months_to_process(now),
            ["2026-12"],
        )

    def test_disabled_grace_period(self):
        now = datetime.fromisoformat(
            "2026-12-01T00:00:00+00:00"
        )

        self.assertEqual(
            months_to_process(now, grace_days=0),
            ["2026-12"],
        )

    def test_war_end_before_midnight(self):
        self.assertEqual(
            war_month("20261130T235959.000Z"),
            "2026-11",
        )

    def test_war_end_after_midnight(self):
        self.assertEqual(
            war_month("20261201T000000.000Z"),
            "2026-12",
        )

    def test_timezone_conversion(self):
        now = datetime.fromisoformat(
            "2026-12-01T00:30:00+01:00"
        )

        self.assertEqual(
            current_month(now),
            "2026-11",
        )


if __name__ == "__main__":
    unittest.main()
