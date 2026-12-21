import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.extraction import clashk_cwl
from scripts.extraction.cwl_collect import group_id


def war(tag, a, b, state="warEnded"):
    return {
        "tag": tag,
        "season": "2026-10-01",
        "state": state,
        "teamSize": 15,
        "clan": {"tag": a, "members": [{"tag": "#P1", "attacks": []}]},
        "opponent": {"tag": b, "members": [{"tag": "#P2", "attacks": []}]},
    }


GROUP = {
    "state": "inWar",
    "season": "2026-10-01",
    "warLeague": {"id": 48000019, "name": "Titan League III"},
    "clans": [{"tag": f"#{t}", "members": []} for t in ("2A", "2B", "2C", "2D", "2E", "2F", "2G", "2H")],
    "rounds": [
        {"warTags": [war("#W1", "#2A", "#2B")]},
        {"warTags": [war("#W2", "#2A", "#2C"), war("#W3", "#2B", "#2D")]},
    ],
}


class FakeClient:
    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def get(self, path):
        self.calls.append(path)
        return self.payload


class TestClashKingCapture(unittest.TestCase):
    def test_season_is_normalized_to_month(self):
        self.assertEqual(clashk_cwl.normalize_season("2026-10-01"), "2026-10")
        self.assertEqual(clashk_cwl.normalize_season("2026-10"), "2026-10")
        with self.assertRaises(ValueError):
            clashk_cwl.normalize_season("2026-13")

    def test_finished_war_tags_can_filter_by_clan(self):
        payload = {"rounds": [{"warTags": [
            war("#W1", "#2A", "#2B"), war("#W2", "#2C", "#2D"),
        ]}]}
        self.assertEqual(clashk_cwl.finished_war_tags(payload), ["#W1", "#W2"])
        self.assertEqual(clashk_cwl.finished_war_tags(payload, "#2A"), ["#W1"])

    def test_clan_rounds_counts_rounds_not_group_wars(self):
        rotation = [
            [("#2A", "#2B"), ("#2C", "#2D"), ("#2E", "#2F"), ("#2G", "#2H")],
            [("#2A", "#2C"), ("#2B", "#2E"), ("#2D", "#2F"), ("#2G", "#2H")],
            [("#2A", "#2D"), ("#2B", "#2F"), ("#2C", "#2G"), ("#2E", "#2H")],
        ]
        payload = {"rounds": [{"warTags": [
            war(f"#W{round_number * 4 + index + 1}", a, b)
            for index, (a, b) in enumerate(rotation[round_number % 3])
        ]} for round_number in range(7)]}
        self.assertEqual(len(clashk_cwl.finished_war_tags(payload)), 28)
        self.assertEqual(len(clashk_cwl.finished_war_tags(payload, "#2A")), 7)
        self.assertEqual(clashk_cwl.clan_rounds(payload), 7)

    def test_expected_rounds_comes_from_the_aggregate(self):
        item = {"rounds": {"won": 5, "tied": 0, "lost": 2}}
        self.assertEqual(clashk_cwl.expected_rounds(item), 7)
        self.assertEqual(clashk_cwl.expected_rounds(None), 7)

    def test_war_validation_requires_members_and_group_clans(self):
        clashk_cwl.validate_war(war("#W1", "#2A", "#2B"), ["#2A", "#2B"], "2026-10")
        with self.assertRaises(ValueError):
            clashk_cwl.validate_war(war("#W1", "#2A", "#ZZ"), ["#2A", "#2B"], "2026-10")
        broken = war("#W1", "#2A", "#2B")
        broken["opponent"]["members"] = []
        with self.assertRaises(ValueError):
            clashk_cwl.validate_war(broken, ["#2A", "#2B"], "2026-10")

    def test_group_is_written_in_the_existing_capture_layout(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            summary = clashk_cwl.capture_group("#2A", "2026-10", root, FakeClient(GROUP))

            expected_id = group_id("2026-10", [f"#{t}" for t in "2A 2B 2C 2D 2E 2F 2G 2H".split()])
            self.assertEqual(summary["group_id"], expected_id)
            self.assertEqual(summary["finished"], 3)
            self.assertEqual(summary["pending"], 0)

            manifest = json.loads((root / "manifest.json").read_text())
            index = json.loads((root / "guerras_index.json").read_text())
            record = manifest["groups"][expected_id]
            self.assertEqual(record["season"], "2026-10")
            self.assertEqual(record["league_id"], "48000019")
            group_file = root / "48000019" / record["group_folder"] / "league_group.json"
            self.assertTrue(group_file.is_file())
            # El grupo se guarda con rondas de tags, como la captura oficial.
            self.assertEqual(json.loads(group_file.read_text())["rounds"][0]["warTags"], ["#W1"])
            self.assertEqual(index["wars"]["#W2"]["round"], 2)
            self.assertTrue(index["wars"]["#W2"]["finished"])

    def test_unfinished_wars_are_saved_but_not_counted(self):
        group = json.loads(json.dumps(GROUP))
        group["rounds"][0]["warTags"] = [war("#W1", "#2A", "#2B", state="inWar")]
        with TemporaryDirectory() as directory:
            summary = clashk_cwl.capture_group("#2A", "2026-10", Path(directory), FakeClient(group))
        self.assertEqual(summary["pending"], 1)
        self.assertEqual(summary["finished"], 2)

    def test_coverage_query_uses_finished_wars_and_exact_seasons(self):
        sql = clashk_cwl.coverage_sql(["#2A"], ["2026-10-01"])
        self.assertIn("bronze.cwl_wars_raw", sql)
        self.assertIn("record:payload.state::string = 'warEnded'", sql)
        self.assertIn("'2026-10'", sql)
        self.assertIn("count(DISTINCT war_tag)", sql)


if __name__ == "__main__":
    unittest.main()
