import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts.common import remote_cwl


class TestRemoteCWLTracking(unittest.TestCase):

    def check_mode(self, mode):
        with TemporaryDirectory() as directory:
            root = Path(directory) / "captures"

            context = {
                "run_id": "test",
                "seasons": ["2026-12"],
                "capture_root": "captures",
                "cwl_options": {
                    "mode": mode,
                    "previous": None,
                },
            }

            with (
                patch.object(
                    remote_cwl,
                    "resolve_data_path",
                    return_value=root,
                ),
                patch.object(
                    remote_cwl,
                    "get_state",
                    return_value=None,
                ),
                patch.object(
                    remote_cwl,
                    "read_remote_json",
                    return_value=None,
                ) as read_remote,
            ):
                remote_cwl.restore_baseline(context)

                self.assertTrue(root.exists())

                if mode == "discover":
                    read_remote.assert_called_once()
                else:
                    read_remote.assert_not_called()

    def test_track_skips_historical_seeds(self):
        self.check_mode("track")

    def test_extract_skips_historical_seeds(self):
        self.check_mode("extract")

    def test_discover_reads_historical_seeds(self):
        self.check_mode("discover")


if __name__ == "__main__":
    unittest.main()
