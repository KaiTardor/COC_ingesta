import unittest

from copy import deepcopy

from scripts.exportar_warlog_incremental import (
    content_hash,
    war_key,
    coverage_key,
    parse_timestamp,
    select_pending_wars,
    select_pending_coverage,
)


class TestWarlogIncremental(unittest.TestCase):

    def setUp(self):
        self.row = {
            "season": "2026-11",
            "war_id": "test_war_001",
            "clan_tag": "#AAA",
            "opponent_tag": "#BBB",
            "fetched_at_utc": "2026-11-27T12:00:00+00:00",
            "source_path": "test.json",
            "payload": {
                "result": "win",
                "teamSize": 15,
                "attacksPerMember": 2,
                "clan": {
                    "tag": "#AAA",
                    "stars": 40,
                },
                "opponent": {
                    "tag": "#BBB",
                    "stars": 35,
                },
            },
        }

        self.key = war_key(self.row)

        self.exported = {
            self.key: (
                (
                    parse_timestamp(
                        self.row["fetched_at_utc"]
                    ).timestamp(),
                    1,
                ),
                content_hash(self.row),
            )
        }

        self.coverage = {
            "season": "2026-11",
            "clan_tag": "#AAA",
            "fetched_at_utc": "2026-11-27T12:00:00+00:00",
            "payload": {
                "status": "ok",
                "wars": 1,
            },
        }

    def test_new_war(self):
        pending, stats = select_pending_wars(
            {self.key: self.row},
            {},
        )

        self.assertEqual(len(pending), 1)
        self.assertEqual(stats["new"], 1)

    def test_unchanged_war(self):
        pending, stats = select_pending_wars(
            {self.key: self.row},
            self.exported,
        )

        self.assertEqual(len(pending), 0)
        self.assertEqual(stats["unchanged"], 1)

    def test_changed_metadata(self):
        row = deepcopy(self.row)

        row["fetched_at_utc"] = (
            "2026-11-28T12:00:00+00:00"
        )

        row["source_path"] = "new_capture.json"

        pending, stats = select_pending_wars(
            {self.key: row},
            self.exported,
        )

        self.assertEqual(len(pending), 0)
        self.assertEqual(stats["unchanged"], 1)

    def test_modified_war(self):
        row = deepcopy(self.row)

        row["fetched_at_utc"] = (
            "2026-11-28T12:00:00+00:00"
        )

        row["payload"]["clan"]["stars"] = 41

        pending, stats = select_pending_wars(
            {self.key: row},
            self.exported,
        )

        self.assertEqual(len(pending), 1)
        self.assertEqual(stats["modified"], 1)

    def test_older_capture(self):
        row = deepcopy(self.row)

        row["fetched_at_utc"] = (
            "2026-11-26T12:00:00+00:00"
        )

        row["payload"]["clan"]["stars"] = 39

        pending, stats = select_pending_wars(
            {self.key: row},
            self.exported,
        )

        self.assertEqual(len(pending), 0)
        self.assertEqual(stats["older"], 1)

    def test_opposite_perspective(self):
        row = deepcopy(self.row)

        row["clan_tag"] = "#BBB"
        row["opponent_tag"] = "#AAA"

        payload = row["payload"]

        payload["clan"], payload["opponent"] = (
            payload["opponent"],
            payload["clan"],
        )

        payload["result"] = "lose"

        key = war_key(row)

        self.assertNotEqual(key, self.key)

        pending, stats = select_pending_wars(
            {key: row},
            self.exported,
        )

        self.assertEqual(len(pending), 1)
        self.assertEqual(stats["new"], 1)

    def test_duplicate_coverage(self):
        exported = {
            coverage_key(self.coverage)
        }

        pending = select_pending_coverage(
            [self.coverage],
            exported,
        )

        self.assertEqual(len(pending), 0)

    def test_new_coverage(self):
        row = deepcopy(self.coverage)

        row["fetched_at_utc"] = (
            "2026-11-28T12:00:00+00:00"
        )

        exported = {
            coverage_key(self.coverage)
        }

        pending = select_pending_coverage(
            [row],
            exported,
        )

        self.assertEqual(len(pending), 1)


if __name__ == "__main__":
    unittest.main()