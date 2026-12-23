import hashlib
import io
import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from scripts.maintenance import cleanup_gold as gold


IDS = [f"202612{day:02d}T010203Z-12345678" for day in range(1, 10)]
ACTIVE = "9fa0639d-0abc-4b04-b895-ff947ed98d30"
ROLLBACK = "c3836acb-a37a-4d3b-add8-315f4b711493"


class GoldRetentionTest(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.jobs.list_runs.return_value = []
        self.client.jobs.get.return_value.settings.tasks = [
            SimpleNamespace(notebook_task=SimpleNamespace(
                notebook_path="notebooks/export_gold", base_parameters={"catalog": "dev_coc"}))
        ]
        self.retention = gold.GoldRetention(self.client, "DEV", "dev_coc", 1, {})
        self.assertEqual(self.retention.worker, "dev")
        self.refs = gold.References(IDS[7], (ACTIVE, IDS[6]), (ROLLBACK, IDS[1]))
        self.directories = set(IDS)

    def inventory(self, path):
        return [SimpleNamespace(name=name, is_directory=True) for name in sorted(self.directories)]

    def test_keeps_three_plus_protected_and_skips_incomplete(self):
        with patch.object(self.retention, "inventory", self.inventory), \
                patch.object(self.retention, "valid_snapshot", side_effect=lambda name: name != IDS[8]):
            plan = self.retention.plan(self.refs)
        self.assertEqual(plan["retained"], [IDS[1], IDS[5], IDS[6], IDS[7]])
        self.assertEqual(plan["incomplete"], [IDS[8]])
        self.assertEqual(plan["candidates"], [IDS[0], IDS[2], IDS[3], IDS[4]])

    def test_pro_keeps_five_and_cannot_access_dev_root(self):
        with self.assertRaises(ValueError):
            gold.GoldRetention(self.client, "PRO", "dev_coc", 1, {})
        with self.assertRaises(ValueError):
            gold.GoldRetention(self.client, "DEV", "pro_coc", 1, {})
        pro = gold.GoldRetention(self.client, "PRO", "pro_coc", 1, {})
        self.assertEqual(pro.worker, "app")
        with patch.object(pro, "inventory", side_effect=self.inventory) as inventory, \
                patch.object(pro, "valid_snapshot", return_value=True):
            plan = pro.plan(self.refs)
        inventory.assert_called_once_with("/Volumes/pro_coc/serving/snapshots")
        self.assertEqual(plan["retained"], [IDS[1], *IDS[4:]])
        self.assertEqual(plan["candidates"], [IDS[0], IDS[2], IDS[3]])

    def test_dry_run_and_repeated_execution(self):
        def delete(path, recursive):
            self.assertTrue(recursive)
            self.assertTrue(path.startswith("/Volumes/dev_coc/serving/snapshots/"))
            self.directories.remove(path.rsplit("/", 1)[1])

        self.client.dbfs.delete.side_effect = delete
        with patch.object(self.retention, "references", return_value=self.refs), \
                patch.object(self.retention, "inventory", self.inventory), \
                patch.object(self.retention, "valid_snapshot", return_value=True):
            report = self.retention.run()
            self.client.dbfs.delete.assert_not_called()
            self.retention.run(execute=True, expected=report["candidates"])
            self.assertEqual(self.retention.run(execute=True)["candidates"], [])
        self.assertEqual(self.client.dbfs.delete.call_count, len(report["candidates"]))

    def test_active_export_or_changing_references_blocks_deletion(self):
        self.client.jobs.list_runs.return_value = [object()]
        with self.assertRaisesRegex(RuntimeError, "activa o en cola"):
            self.retention.run(execute=True)
        self.client.jobs.list_runs.return_value = []
        changed = gold.References(IDS[8], self.refs.active, self.refs.rollback)
        with patch.object(self.retention, "references", side_effect=[self.refs, changed]), \
                patch.object(self.retention, "inventory", self.inventory), \
                patch.object(self.retention, "valid_snapshot", return_value=True), \
                self.assertRaisesRegex(RuntimeError, "Cambió el inventario"):
            self.retention.run(execute=True)
        self.client.dbfs.delete.assert_not_called()

    def test_missing_protected_snapshot_blocks_deletion(self):
        self.directories.remove(self.refs.rollback[1])
        with patch.object(self.retention, "references", return_value=self.refs), \
                patch.object(self.retention, "inventory", self.inventory), \
                patch.object(self.retention, "valid_snapshot", return_value=True), \
                self.assertRaisesRegex(RuntimeError, "protegidos"):
            self.retention.run(execute=True)
        self.client.dbfs.delete.assert_not_called()

    def test_controlled_execution_rejects_unexpected_candidates(self):
        with patch.object(self.retention, "references", return_value=self.refs), \
                patch.object(self.retention, "inventory", self.inventory), \
                patch.object(self.retention, "valid_snapshot", return_value=True), \
                self.assertRaisesRegex(RuntimeError, "candidatos han cambiado"):
            self.retention.run(execute=True, expected=[IDS[0]])
        self.client.dbfs.delete.assert_not_called()

    def test_manifest_written_does_not_make_an_incomplete_export_eligible(self):
        parquet = b"a" * 40
        tables = {name: {"file": f"{name}.parquet", "size_bytes": 40, "rows": 1,
                         "delta_version": 1, "sha256": hashlib.sha256(parquet).hexdigest()}
                  for name in gold.DEV_TABLES}
        manifest = {"snapshot_id": IDS[0], "catalog": "dev_coc", "schema": "gold", "format_version": 1,
                    "created_at_utc": "2026-12-01T01:02:03+00:00",
                    "tables": tables, "total_rows": len(tables), "total_bytes": 40 * len(tables)}
        self.client.files.download.side_effect = lambda path: SimpleNamespace(
            contents=io.BytesIO(json.dumps(manifest).encode() if path.endswith(".json") else parquet))
        entries = [SimpleNamespace(name=metadata["file"], file_size=40, is_directory=False, last_modified=1)
                   for metadata in tables.values()]
        entries.append(SimpleNamespace(name="manifest.json", file_size=600, is_directory=False, last_modified=1))
        self.client.files.list_directory_contents.return_value = entries
        self.assertTrue(self.retention.valid_snapshot(IDS[0]))
        parquet = b"b" * 40
        entries[0].last_modified = 2
        self.assertFalse(self.retention.valid_snapshot(IDS[0]))
        entries[0].file_size = 39
        self.assertFalse(self.retention.valid_snapshot(IDS[0]))
        entries.pop(0)
        self.assertFalse(self.retention.valid_snapshot(IDS[0]))

    def _valid_snapshot_fixture(self, retention, catalog, table_names):
        parquet = b"a" * 40
        tables = {name: {"file": f"{name}.parquet", "size_bytes": 40, "rows": 1,
                         "delta_version": 1, "sha256": hashlib.sha256(parquet).hexdigest()}
                  for name in table_names}
        manifest = {"snapshot_id": IDS[0], "catalog": catalog, "schema": "gold", "format_version": 1,
                    "created_at_utc": "2026-12-01T01:02:03+00:00",
                    "tables": tables, "total_rows": len(tables), "total_bytes": 40 * len(tables)}
        self.client.files.download.side_effect = lambda path: SimpleNamespace(
            contents=io.BytesIO(json.dumps(manifest).encode() if path.endswith(".json") else parquet))
        entries = [SimpleNamespace(name=metadata["file"], file_size=40, is_directory=False, last_modified=1)
                   for metadata in tables.values()]
        entries.append(SimpleNamespace(name="manifest.json", file_size=600, is_directory=False, last_modified=1))
        self.client.files.list_directory_contents.return_value = entries
        return self.assertTrue(retention.valid_snapshot(IDS[0]))

    def test_pro_accepts_thirteen_and_fifteen_table_snapshots(self):
        pro = gold.GoldRetention(self.client, "PRO", "pro_coc", 1, {})
        self._valid_snapshot_fixture(pro, "pro_coc", gold.TABLES)
        self._valid_snapshot_fixture(pro, "pro_coc", gold.DEV_TABLES)


class WebReferencesTest(unittest.TestCase):
    def test_explicit_worker_history_and_legacy_mapping(self):
        def deployment(identifier, date, version):
            return {"id": identifier, "created_on": f"2026-12-{date}T00:00:00Z",
                    "versions": [{"version_id": version, "percentage": 100}]}

        current = deployment("active", "19", ACTIVE)
        previous = deployment("previous", "18", ROLLBACK)
        releases = {
            ACTIVE: {"id": ACTIVE, "annotations": {"workers/message": f"DEV release sha256:{'a' * 64}; gold={IDS[6]}"}},
            ROLLBACK: {"id": ROLLBACK, "annotations": {"workers/message": f"DEV release sha256:{'b' * 64}"}},
        }

        def worker_command(worker, command, action, version=None):
            self.assertEqual(worker, "dev")
            return {"status": current, "list": [previous, current],
                    "view": releases.get(version)}[action]

        manifest = {"snapshot_id": IDS[6], "format_version": 2}
        data = json.dumps(manifest).encode()
        pointer = {**manifest, "sha256": hashlib.sha256(data).hexdigest()}
        with patch.object(gold, "wrangler", side_effect=worker_command), \
                patch.object(gold, "hosted", side_effect=[(b"", pointer), (data, manifest)]):
            with self.assertRaisesRegex(ValueError, "ID de snapshot"):
                gold.web_references("dev", "DEV", {})
            self.assertEqual(
                gold.web_references("dev", "DEV", {ROLLBACK: IDS[1]}),
                ((ACTIVE, IDS[6]), (ROLLBACK, IDS[1])),
            )
