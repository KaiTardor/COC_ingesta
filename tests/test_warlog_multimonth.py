import inspect
import unittest

from unittest.mock import patch

from scripts.extraction.buscar_guerras_normales import (
    collect_clan,
    collect_clan_months,
)


MODULE = "scripts.extraction.buscar_guerras_normales"


def make_war(end_time, attacks_per_member=2):
    return {
        "endTime": end_time,
        "result": "win",
        "attacksPerMember": attacks_per_member,
        "clan": {"tag": "#AAA"},
        "opponent": {"tag": "#BBB"},
    }


class TestWarlogMultimonth(unittest.TestCase):

    def setUp(self):
        self.wars = [
            make_war("20261130T235959.000Z"),
            make_war("20261201T000000.000Z"),
            make_war("20261020T120000.000Z"),
            make_war("20261202T120000.000Z", 1),
        ]

    def test_not_generator(self):
        self.assertFalse(
            inspect.isgeneratorfunction(collect_clan)
        )

    def test_one_extraction_for_two_months(self):
        with patch(
            f"{MODULE}.warlog",
            return_value=iter(self.wars),
        ) as api:

            collect_clan_months(
                "#AAA",
                ["2026-11", "2026-12"],
                "token",
            )

        api.assert_called_once_with("#AAA", "token")

    def test_season_distribution(self):
        with patch(
            f"{MODULE}.warlog",
            return_value=iter(self.wars),
        ):
            result = collect_clan_months(
                "#AAA",
                ["2026-11", "2026-12"],
                "token",
            )

        self.assertEqual(len(result["2026-11"][0]), 1)
        self.assertEqual(len(result["2026-12"][0]), 1)

        self.assertEqual(
            result["2026-11"][0][0]["month"],
            "2026-11",
        )

        self.assertEqual(
            result["2026-12"][0][0]["month"],
            "2026-12",
        )

    def test_single_month_compatibility(self):
        with patch(
            f"{MODULE}.warlog",
            return_value=iter(self.wars),
        ):
            wars, summary = collect_clan(
                "#AAA",
                "2026-11",
                "token",
            )

        self.assertEqual(len(wars), 1)
        self.assertEqual(summary["status"], "ok")

    def test_empty_month_coverage(self):
        with patch(
            f"{MODULE}.warlog",
            return_value=iter(self.wars),
        ):
            result = collect_clan_months(
                "#AAA",
                ["2026-11", "2027-01"],
                "token",
            )

        wars, summary = result["2027-01"]

        self.assertEqual(wars, [])
        self.assertEqual(summary["wars"], 0)
        self.assertEqual(summary["status"], "ok")

    def test_duplicate_war(self):
        with patch(
            f"{MODULE}.warlog",
            return_value=iter([self.wars[0]] * 2),
        ):
            result = collect_clan_months(
                "#AAA",
                ["2026-11"],
                "token",
            )

        self.assertEqual(len(result["2026-11"][0]), 1)


if __name__ == "__main__":
    unittest.main()
