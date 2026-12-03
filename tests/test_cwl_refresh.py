import unittest

from datetime import datetime, timezone
from unittest.mock import patch

from scripts.extraction import cwl_collect


class TestCWLRefresh(unittest.TestCase):

    def setUp(self):
        self.reference = datetime(
            2026, 12, 3, 12, 0,
            tzinfo=timezone.utc,
        )

    def ready(self, war, exists=True):
        with (
            patch.object(cwl_collect, "war_file") as path,
            patch.object(
                cwl_collect, "read",
                return_value=war,
            ),
            patch.object(cwl_collect, "validate_war"),
        ):
            path.return_value.exists.return_value = exists

            return cwl_collect.war_ready_for_refresh(
                None,
                {},
                "#TAG",
                self.reference,
            )

    def test_not_downloaded(self):
        self.assertTrue(
            self.ready({}, exists=False)
        )

    def test_finished(self):
        self.assertFalse(
            self.ready({"state": "warEnded"})
        )

    def test_preparation(self):
        self.assertFalse(self.ready({
            "state": "preparation",
            "endTime": "20261204T120000.000Z",
        }))

    def test_in_progress(self):
        self.assertFalse(self.ready({
            "state": "inWar",
            "endTime": "20261203T180000.000Z",
        }))

    def test_end_time_reached(self):
        self.assertTrue(self.ready({
            "state": "inWar",
            "endTime": "20261203T120000.000Z",
        }))

    def test_end_time_passed(self):
        self.assertTrue(self.ready({
            "state": "inWar",
            "endTime": "20261203T100000.000Z",
        }))

    def test_missing_end_time(self):
        self.assertTrue(
            self.ready({"state": "inWar"})
        )

    def test_invalid_end_time(self):
        self.assertTrue(self.ready({
            "state": "inWar",
            "endTime": "invalid",
        }))

    def test_unknown_state(self):
        self.assertTrue(
            self.ready({"state": "unknown"})
        )


if __name__ == "__main__":
    unittest.main()
