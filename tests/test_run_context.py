import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

from scripts.orchestration.run_context import (
    create_context,
    load_context,
    reserve_batch,
    published_batches,
    pending_batches,
    relative_data_path,
    resolve_data_path,
)


MODULE = "scripts.orchestration.run_context"


class TestRunContext(unittest.TestCase):

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.root = Path(self.temp.name)
        self.export = self.root / "export"
        self.run_id = str(uuid4())

        patches = patch.multiple(
            MODULE,
            DATA_ROOT=self.root,
            RUNS_ROOT=self.root / "runs",
            EXPORT_ROOT=self.export,
        )

        patches.start()
        self.addCleanup(patches.stop)

    def create(self):
        return create_context(
            self.run_id,
            "warlog",
            ["2026-11", "2026-12"],
            self.root / "wars" / "tracking",
            clans=["#AAA", "#BBB", "#AAA"],
        )

    def test_create_and_load(self):
        context = self.create()

        self.assertEqual(
            context,
            load_context(self.run_id),
        )

    def test_unique_clans(self):
        context = self.create()

        self.assertEqual(
            context["clans"],
            ["#AAA", "#BBB"],
        )

    def test_relative_path(self):
        self.assertEqual(
            relative_data_path(
                self.root / "wars" / "tracking"
            ),
            "wars/tracking",
        )

    def test_resolve_path(self):
        self.assertEqual(
            resolve_data_path("wars/tracking"),
            self.root / "wars" / "tracking",
        )

    def test_path_escape(self):
        with self.assertRaises(ValueError):
            resolve_data_path("../outside")

    def test_duplicate_context(self):
        self.create()

        with self.assertRaises(FileExistsError):
            self.create()

    def test_existing_batches(self):
        folder = self.export / "2026-11" / "lote_905"

        folder.mkdir(parents=True)

        context = self.create()

        self.assertEqual(
            context["initial_batches"],
            ["2026-11/lote_905"],
        )

    def test_reserve_batch(self):
        self.create()

        context = reserve_batch(
            self.run_id,
            "2026-11",
            "lote_906",
        )

        self.assertEqual(
            context["reserved_batches"],
            ["2026-11/lote_906"],
        )

    def test_reservation_idempotent(self):
        self.create()

        for _ in range(2):
            context = reserve_batch(
                self.run_id,
                "2026-11",
                "lote_906",
            )

        self.assertEqual(
            len(context["reserved_batches"]),
            1,
        )

    def test_reject_existing_batch(self):
        folder = self.export / "2026-11" / "lote_905"

        folder.mkdir(parents=True)

        self.create()

        with self.assertRaises(ValueError):
            reserve_batch(
                self.run_id,
                "2026-11",
                "lote_905",
            )

    def test_reject_foreign_season(self):
        self.create()

        with self.assertRaises(ValueError):
            reserve_batch(
                self.run_id,
                "2027-01",
                "lote_001",
            )

    def test_recover_published_batch(self):
        self.create()

        reserve_batch(
            self.run_id,
            "2026-11",
            "lote_906",
        )

        folder = self.export / "2026-11" / "lote_906"

        folder.mkdir(parents=True)

        (folder / "manifest_ingesta.json").write_text(
            "{}",
            encoding="utf-8",
        )

        self.assertEqual(
            published_batches(self.run_id),
            [folder],
        )

        self.assertEqual(
            pending_batches(self.run_id),
            [],
        )

    def test_recover_pending_batch(self):
        self.create()

        reserve_batch(
            self.run_id,
            "2026-12",
            "lote_001",
        )

        self.assertEqual(
            pending_batches(self.run_id),
            [
                self.export / "2026-12" / "lote_001"
            ],
        )

        self.assertEqual(
            published_batches(self.run_id),
            [],
        )


if __name__ == "__main__":
    unittest.main()
