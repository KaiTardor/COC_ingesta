import unittest

from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.gestion_lotes import next_batch


class TestGestionLotes(unittest.TestCase):

    def setUp(self):
        self.temp = TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.month = "2026-11"

    def tearDown(self):
        self.temp.cleanup()

    def create_batch(self, batch):
        path = self.root / self.month / batch
        path.mkdir(parents=True)

    def test_empty_season(self):
        self.assertEqual(
            next_batch(self.root, self.month),
            "lote_001",
        )

    def test_existing_batches(self):
        self.create_batch("lote_001")
        self.create_batch("lote_002")

        self.assertEqual(
            next_batch(self.root, self.month),
            "lote_003",
        )

    def test_non_consecutive_batches(self):
        self.create_batch("lote_001")
        self.create_batch("lote_900")

        self.assertEqual(
            next_batch(self.root, self.month),
            "lote_901",
        )

    def test_unrelated_directories(self):
        self.create_batch("lote_002")
        self.create_batch("backup")
        self.create_batch("lote_invalid")

        self.assertEqual(
            next_batch(self.root, self.month),
            "lote_003",
        )

    def test_independent_seasons(self):
        self.create_batch("lote_900")

        self.assertEqual(
            next_batch(self.root, "2026-12"),
            "lote_001",
        )


if __name__ == "__main__":
    unittest.main()