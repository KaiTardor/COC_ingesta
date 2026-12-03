import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch, Mock
from types import SimpleNamespace

from scripts.extraction import cwl_collect
from scripts.orchestration import cwl_monthly
from scripts.tracking.gestionar_tracking import (
    cwl_tracked_clans,
)


class TestCWLTracking(unittest.TestCase):

    def test_tracking_selection(self):
        with patch(
            "scripts.tracking.gestionar_tracking.execute_sql",
            return_value=[
                ("#2000C92CR",),
                ("#2002CR9VR",),
            ],
        ) as execute_sql:

            tags = cwl_tracked_clans()

            self.assertEqual(len(tags), 2)

            sql = execute_sql.call_args.args[0]

            self.assertIn("tracking_status = 'ACTIVE'", sql)
            self.assertIn("tracking_until", sql)
            self.assertIn("manual_tracking", sql)

    def test_explicit_seeds(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "seeds.txt"

            path.write_text(
                "#2000C92CR\n"
                "#2002CR9VR\n"
                "#2000C92CR\n",
                encoding="utf-8",
            )

            tags = cwl_collect.explicit_tags(path)

            self.assertEqual(len(tags), 2)

    def test_no_random_discovery(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            seeds = root / "seeds.txt"

            seeds.write_text(
                "#2000C92CR\n",
                encoding="utf-8",
            )

            args = SimpleNamespace(
                seed_file=seeds,
                division=None,
                max_per_division=24,
            )

            state = {
                "groups": {},
                "archived": {},
                "attempts": {},
            }

            catalog = {"divisions": {}}

            with (
                patch.object(
                    cwl_collect, "classify_pending"
                ),
                patch.object(
                    cwl_collect, "search_tags"
                ) as search,
                patch.object(
                    cwl_collect, "previous_tags"
                ) as previous,
                patch.object(
                    cwl_collect, "capture_candidate"
                ) as capture,
            ):
                cwl_collect.collect(
                    args, root, state, catalog, Mock(budget=3000, count=0)
                )

                search.assert_not_called()
                previous.assert_not_called()
                capture.assert_called_once()

                self.assertEqual(
                    capture.call_args.args[-1],
                    "#2000C92CR",
                )

    def test_only_tracked_groups_selected(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            seeds = root / "seeds.txt"

            seeds.write_text(
                "#2000C92CR\n",
                encoding="utf-8",
            )

            tracked = {
                "clan_tags": ["#2000C92CR"],
                "division_slug": "gold-1",
            }

            untracked = {
                "clan_tags": ["#2002CR9VR"],
                "division_slug": "gold-1",
            }

            state = {
                "groups": {
                    "tracked": tracked,
                    "untracked": untracked,
                },
                "archived": {},
                "attempts": {},
            }

            args = SimpleNamespace(
                seed_file=seeds,
                division=None,
                max_per_division=24,
            )

            with (
                patch.object(
                    cwl_collect, "classify_pending"
                ),
                patch.object(
                    cwl_collect, "download_wars"
                ) as download,
                patch.object(
                    cwl_collect, "capture_candidate"
                ),
            ):
                cwl_collect.collect(
                    args,
                    root,
                    state,
                    {"divisions": {}},
                    Mock(budget=3000, count=0),
                )

                download.assert_called_once()

                self.assertEqual(
                    download.call_args.args[2],
                    tracked,
                )

    def test_track_command(self):
        context = {
            "run_id": "test_tracking",
            "capture_root": "captures",
            "seasons": ["2026-12"],
            "clans": ["#2000C92CR"],
            "cwl_options": {
                "mode": "track",
                "budget": 3000,
                "cap": 24,
                "previous": None,
            },
        }

        with TemporaryDirectory() as directory:
            root = Path(directory)

            with (
                patch.object(
                    cwl_monthly, "RUNS_ROOT", root
                ),
                patch.object(
                    cwl_monthly,
                    "resolve_data_path",
                    return_value=root / "captures",
                ),
                patch.object(
                    cwl_monthly.subprocess, "run"
                ) as run,
            ):
                cwl_monthly.extract_cycle(context)

                command = run.call_args.args[0]

                self.assertIn("--seed-file", command)
                self.assertNotIn("--previous", command)

                self.assertEqual(
                    command[
                        command.index("--search-pages") + 1
                    ],
                    "0",
                )

                seeds = Path(
                    command[
                        command.index("--seed-file") + 1
                    ]
                )

                self.assertEqual(
                    seeds.read_text().splitlines(),
                    context["clans"],
                )


    def test_discovery_budget_restored(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            seeds = root / "seeds.txt"
            seeds.write_text("#2000C92CR", encoding="utf-8")

            args = SimpleNamespace(
                seed_file=seeds,
                division=None,
                max_per_division=24,
            )

            state = {
                "groups": {},
                "archived": {},
                "attempts": {},
            }

            client = Mock(budget=3000, count=0)

            def exhaust_budget(*args):
                self.assertEqual(client.budget, 900)
                client.count = 900
                raise cwl_collect.BudgetExceeded()

            with (
                patch.object(cwl_collect, "classify_pending"),
                patch.object(
                    cwl_collect,
                    "capture_candidate",
                    side_effect=exhaust_budget,
                ),
                patch.object(
                    cwl_collect,
                    "search_tags",
                ) as search,
            ):
                cwl_collect.collect(
                    args, root, state,
                    {"divisions": {}},
                    client,
                )

                self.assertEqual(client.budget, 3000)
                self.assertEqual(client.count, 900)
                search.assert_not_called()


    def test_least_recently_served_first(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            seeds = root / "seeds.txt"

            seeds.write_text(
                "#2000C92CR #2002CR9VR #Q8C8QRL2",
                encoding="utf-8",
            )

            args = SimpleNamespace(
                seed_file=seeds,
                division=None,
                max_per_division=24,
            )

            recent = {
                "clan_tags": ["#2000C92CR"],
                "division_slug": "gold-1",
                "last_served_at_utc": "2026-12-03T10:00:00+00:00",
            }

            older = {
                "clan_tags": ["#2002CR9VR"],
                "division_slug": "gold-1",
                "last_served_at_utc": "2026-12-02T10:00:00+00:00",
            }

            never = {
                "clan_tags": ["#Q8C8QRL2"],
                "division_slug": "gold-1",
            }

            state = {
                "groups": {
                    "recent": recent,
                    "older": older,
                    "never": never,
                },
                "archived": {},
                "attempts": {},
            }

            with (
                patch.object(cwl_collect, "classify_pending"),
                patch.object(cwl_collect, "capture_candidate"),
                patch.object(
                    cwl_collect, "download_wars"
                ) as download,
            ):
                cwl_collect.collect(
                    args,
                    root,
                    state,
                    {"divisions": {}},
                    Mock(budget=3000, count=0),
                )

                order = [
                    call.args[2]
                    for call in download.call_args_list
                ]

                self.assertEqual(
                    order,
                    [never, older, recent],
                )


if __name__ == "__main__":
    unittest.main()
