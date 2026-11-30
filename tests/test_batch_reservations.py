import unittest

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

from scripts.batches.gestion_lotes import (
    next_batch,
    reserved_batches,
)

from scripts.batches.publicar_lote import publish_batch

from scripts.orchestration.run_context import (
    create_context,
    reserve_batch,
    published_batches,
    pending_batches,
)


CONTEXT = "scripts.orchestration.run_context"
BATCHES = "scripts.batches.gestion_lotes"
PUBLISH = "scripts.batches.publicar_lote"


class TestBatchReservations(unittest.TestCase):

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)

        self.root = Path(temp.name)
        self.export = self.root / "export"
        self.runs = self.root / "runs"

        self.run_id = str(uuid4())

        configurations = [
            patch.multiple(
                CONTEXT,
                DATA_ROOT=self.root,
                RUNS_ROOT=self.runs,
                EXPORT_ROOT=self.export,
            ),
            patch.multiple(
                BATCHES,
                RUNS_ROOT=self.runs,
                EXPORT_ROOT=self.export,
            ),
            patch(
                f"{PUBLISH}.EXPORT_ROOT",
                self.export,
            ),
        ]

        for configuration in configurations:
            configuration.start()
            self.addCleanup(configuration.stop)

        create_context(
            self.run_id,
            "warlog",
            ["2026-12"],
            self.root / "wars",
        )

    def test_reserved_batch_is_detected(self):
        reserve_batch(
            self.run_id,
            "2026-12",
            "lote_001",
        )

        self.assertEqual(
            reserved_batches(
                self.export,
                "2026-12",
            ),
            {"lote_001": self.run_id},
        )

    def test_next_batch_respects_reservation(self):
        reserve_batch(
            self.run_id,
            "2026-12",
            "lote_001",
        )

        self.assertEqual(
            next_batch(self.export, "2026-12"),
            "lote_002",
        )

    def test_manual_publication_rejects_reservation(self):
        reserve_batch(
            self.run_id,
            "2026-12",
            "lote_001",
        )

        with self.assertRaises(RuntimeError):
            with publish_batch(
                self.export,
                "2026-12",
                "normales",
                batch="lote_001",
            ):
                pass

    def test_failed_publication_keeps_reservation(self):
        with self.assertRaises(RuntimeError):
            with publish_batch(
                self.export,
                "2026-12",
                "normales",
                run_id=self.run_id,
            ):
                raise RuntimeError("Interrupción simulada")

        self.assertEqual(
            pending_batches(self.run_id),
            [
                self.export
                / "2026-12"
                / "lote_001"
            ],
        )

        self.assertEqual(
            published_batches(self.run_id),
            [],
        )

    def test_recovery_reuses_reserved_identifier(self):
        reserve_batch(
            self.run_id,
            "2026-12",
            "lote_001",
        )

        with patch(
            f"{PUBLISH}.inventory",
            return_value={"kind": "normales"},
        ):
            with publish_batch(
                self.export,
                "2026-12",
                "normales",
                run_id=self.run_id,
            ) as (temporary, destination):

                self.assertEqual(
                    destination.name,
                    "lote_001",
                )

                (temporary / "example.ndjson").write_text(
                    "{}\n",
                    encoding="utf-8",
                )

        self.assertEqual(
            published_batches(self.run_id),
            [
                self.export
                / "2026-12"
                / "lote_001"
            ],
        )

    def test_incompatible_batch_kind(self):
        with self.assertRaises(ValueError):
            with publish_batch(
                self.export,
                "2026-12",
                "cwl",
                run_id=self.run_id,
            ):
                pass

    def test_foreign_season(self):
        with self.assertRaises(ValueError):
            with publish_batch(
                self.export,
                "2027-01",
                "normales",
                run_id=self.run_id,
            ):
                pass


if __name__ == "__main__":
    unittest.main()
