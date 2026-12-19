import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts.tracking.activar_clan import (
    load_tags,
    build_merge,
    activate_clans,
)


class TestTrackingSeeds(unittest.TestCase):

    def test_multiple_tags(self):
        tags = load_tags([
            "#2000C92CR",
            "#2002CR9VR",
        ])

        self.assertEqual(len(tags), 2)

    def test_duplicate_tags(self):
        tags = load_tags([
            "#2000C92CR",
            "#2000C92CR",
        ])

        self.assertEqual(tags, ["#2000C92CR"])

    def test_seed_file(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "seeds.txt"

            path.write_text(
                "#2000C92CR\n"
                "#2002CR9VR\n"
                "#2000C92CR\n",
                encoding="utf-8",
            )

            tags = load_tags(seeds=[path])

            self.assertEqual(len(tags), 2)

    def test_mixed_separators(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "seeds.txt"

            path.write_text(
                "#2000C92CR, #2002CR9VR;"
                "\n#2000C92CR",
                encoding="utf-8",
            )

            self.assertEqual(
                len(load_tags(seeds=[path])),
                2,
            )

    def test_empty_seeds(self):
        with self.assertRaises(ValueError):
            load_tags([])

    def test_invalid_tag(self):
        with self.assertRaises(ValueError):
            load_tags(["INVALID!"])

    def test_single_merge(self):
        with patch(
            "scripts.tracking.activar_clan.execute_sql"
        ) as execute_sql:
            with patch(
                "scripts.tracking.recovery_requests.register_requests"
            ) as register_requests:

                activate_clans(
                    ["#2000C92CR", "#2002CR9VR"],
                    manual=True,
                    execute=True,
                )

            execute_sql.assert_called_once()
            register_requests.assert_called_once()

    def test_inspection_does_not_write(self):
        with patch(
            "scripts.tracking.activar_clan.execute_sql"
        ) as execute_sql:

            activate_clans(
                ["#2000C92CR"],
                manual=True,
                execute=False,
            )

            execute_sql.assert_not_called()

    def test_merge_deduplication(self):
        sql = build_merge([
            "#2000C92CR",
            "#2000C92CR",
        ])

        self.assertEqual(
            sql.count("'#2000C92CR'"),
            1,
        )


if __name__ == "__main__":
    unittest.main()
