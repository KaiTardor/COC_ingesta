import re
import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from uuid import uuid4


WORKER = Path(__file__).resolve().parents[1] / "worker" / "activation"
INSERT = re.search(
    r"export const insertRequest = `([^`]+)`",
    (WORKER / "index.mjs").read_text(),
)[1]


class TestConcurrentPublicRequests(unittest.TestCase):
    def submit(self, same_tag):
        with TemporaryDirectory() as root:
            path = Path(root) / "inbox.db"
            with sqlite3.connect(path) as db:
                db.execute("PRAGMA journal_mode=WAL")
                for migration in sorted((WORKER / "migrations").glob("*.sql")):
                    db.executescript(migration.read_text())
            writers = 16
            barrier = Barrier(writers)

            def insert(index):
                tag = "#2PY" if same_tag else f"#2PY{index}"
                with sqlite3.connect(path, timeout=15) as db:
                    barrier.wait(timeout=10)
                    return db.execute(INSERT, (
                        str(uuid4()), tag, "activate", None, None, "same-ip",
                    )).rowcount

            with ThreadPoolExecutor(max_workers=writers) as pool:
                written = sum(pool.map(insert, range(writers)))
            with sqlite3.connect(path) as db:
                persisted = db.execute("SELECT status FROM public_requests").fetchall()
            self.assertEqual(persisted, [("received",)] * written)
            return written

    def test_concurrent_duplicate_submissions_write_one_pending_request(self):
        self.assertEqual(self.submit(same_tag=True), 1)

    def test_concurrent_distinct_submissions_respect_ip_limit(self):
        self.assertEqual(self.submit(same_tag=False), 10)
