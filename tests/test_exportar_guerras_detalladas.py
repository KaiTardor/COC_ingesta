import unittest

from copy import deepcopy
from pathlib import Path

from scripts.exportar_guerras_detalladas import (
    capture_rank,
    content_hash,
    select_latest_captures,
    select_pending_captures,
)


def make_capture():
    return {
        "season": "2026-11",
        "war_id": "test_war_001",
        "war_state": "warEnded",
        "fetched_at_utc": "2026-11-27T12:00:00+00:00",
        "payload": {
            "state": "warEnded",
            "clan": {
                "tag": "#AAA",
                "stars": 10,
            },
            "opponent": {
                "tag": "#BBB",
                "stars": 8,
            },
        },
    }


class TestIncrementalExport(unittest.TestCase):

    def setUp(self):
        self.record = make_capture()
        self.path = Path("test.json")

        self.exported = {
            self.record["war_id"]: capture_rank(
                self.record
            )
        }

    def test_new_war(self):
        pending, stats = select_pending_captures(
            [(self.path, self.record)],
            {},
        )

        self.assertEqual(len(pending), 1)
        self.assertEqual(stats["new"], 1)

    def test_unchanged_war(self):
        pending, stats = select_pending_captures(
            [(self.path, self.record)],
            self.exported,
        )

        self.assertEqual(len(pending), 0)
        self.assertEqual(stats["unchanged"], 1)

    def test_new_timestamp_same_content(self):
        record = deepcopy(self.record)

        record["fetched_at_utc"] = (
            "2026-11-27T15:00:00+00:00"
        )

        pending, stats = select_pending_captures(
            [(self.path, record)],
            self.exported,
        )

        self.assertEqual(len(pending), 0)
        self.assertEqual(stats["unchanged"], 1)

    def test_modified_war(self):
        record = deepcopy(self.record)

        record["fetched_at_utc"] = (
            "2026-11-27T15:00:00+00:00"
        )

        record["payload"]["clan"]["stars"] = 11

        pending, stats = select_pending_captures(
            [(self.path, record)],
            self.exported,
        )

        self.assertEqual(len(pending), 1)
        self.assertEqual(stats["modified"], 1)

    def test_older_capture(self):
        record = deepcopy(self.record)

        record["fetched_at_utc"] = (
            "2026-11-27T10:00:00+00:00"
        )

        record["payload"]["clan"]["stars"] = 9

        pending, stats = select_pending_captures(
            [(self.path, record)],
            self.exported,
        )

        self.assertEqual(len(pending), 0)
        self.assertEqual(stats["older"], 1)

    def test_opposite_perspective(self):
        record = deepcopy(self.record)

        payload = record["payload"]

        payload["clan"], payload["opponent"] = (
            payload["opponent"],
            payload["clan"],
        )

        self.assertEqual(
            content_hash(record),
            content_hash(self.record),
        )

    def test_latest_capture(self):
        record = deepcopy(self.record)

        record["fetched_at_utc"] = (
            "2026-11-27T15:00:00+00:00"
        )

        record["payload"]["clan"]["stars"] = 11

        selected = select_latest_captures([
            (Path("old.json"), self.record),
            (Path("new.json"), record),
        ])

        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0][1], record)


if __name__ == "__main__":
    unittest.main()