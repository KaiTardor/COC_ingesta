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
                    args, root, state, catalog, Mock()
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
                    Mock(),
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


if __name__ == "__main__":
    unittest.main()
