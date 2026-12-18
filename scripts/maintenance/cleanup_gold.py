"""Retención de snapshots inmutables de Gold, independiente de landing."""

import argparse
import hashlib
import json
import os
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import UUID

from databricks.sdk.errors import NotFound

from scripts.common.databricks import retry_http, workspace_client


SNAPSHOT = re.compile(r"[0-9]{8}T[0-9]{6}Z-[a-f0-9]{8}")
HASH = re.compile(r"[a-f0-9]{64}")
TABLES = {
    "dim_clan", "dim_player", "dim_month", "dim_division", "dim_cwl_group",
    "fct_war_results", "fct_war_attacks", "fct_war_player_participation",
    "cwl_player_performance", "cwl_round_performance", "player_war_performance",
    "town_hall_matchups", "war_format_comparison",
}
DEV_TABLES = TABLES | {"clan_tracking_status", "clan_recovery_status"}
POLICIES = {
    "DEV": ("dev_coc", "clanreport-web-dev", 3),
    "PRO": ("pro_coc", "clanreport-web", 5),
}
MAX_JSON = 256 * 1024


def snapshot(value):
    if not isinstance(value, str) or not SNAPSHOT.fullmatch(value):
        raise ValueError("ID de snapshot no válido")
    datetime.strptime(value[:16], "%Y%m%dT%H%M%SZ")
    return value


def read_json(stream):
    data = stream.read(MAX_JSON + 1)
    if len(data) > MAX_JSON:
        raise ValueError("Manifiesto demasiado grande")
    document = json.loads(data)
    if not isinstance(document, dict):
        raise ValueError("JSON de snapshot no válido")
    return data, document


def hosted(worker, path):
    request = Request(f"https://{worker}.clanreport.workers.dev/{path}",
                      headers={"Cache-Control": "no-cache", "User-Agent": "ClanReport Gold retention"})
    for attempt in range(3):
        try:
            with urlopen(request, timeout=20) as response:
                if response.geturl() != request.full_url:
                    raise RuntimeError("Redirección inesperada en Cloudflare")
                return read_json(response)
        except URLError as error:
            if attempt == 2 or (isinstance(error, HTTPError) and error.code < 500):
                raise
            sleep(attempt + 1)


def wrangler(worker, *args):
    return json.loads(subprocess.check_output(
        ["npx", "--yes", "wrangler@4.173.1", *args, "--name", worker, "--json"],
        timeout=120,
    ))


def deployed_version(deployment):
    versions = deployment["versions"]
    if len(versions) != 1 or versions[0]["percentage"] != 100:
        raise RuntimeError("No hay una única versión de Cloudflare al 100 %")
    return str(UUID(versions[0]["version_id"]))


def web_references(worker, environment, legacy_versions):
    current = wrangler(worker, "deployments", "status")
    active = deployed_version(current)
    history = sorted(wrangler(worker, "deployments", "list"),
                     key=lambda item: item["created_on"], reverse=True)
    if not history or history[0]["id"] != current["id"]:
        raise RuntimeError("El historial no coincide con el despliegue activo")
    rollback = next((version for entry in history[1:]
                     if (version := deployed_version(entry)) != active), None)
    if rollback is None:
        raise RuntimeError("No se pudo identificar la versión de rollback")

    def version_snapshot(version):
        details = wrangler(worker, "versions", "view", version)
        if details["id"] != version:
            raise RuntimeError("Cloudflare devolvió otra versión")
        message = (details.get("annotations") or {}).get("workers/message", "")
        match = re.fullmatch(rf"{environment} release sha256:[a-f0-9]{{64}}(?:; gold=({SNAPSHOT.pattern}))?", message)
        if not match:
            raise RuntimeError("La versión no pertenece a una publicación gestionada")
        return snapshot(match[1] or legacy_versions.get(version))

    published_snapshot = version_snapshot(active)
    rollback_snapshot = version_snapshot(rollback)
    _, pointer = hosted(worker, "current.json")
    if pointer.get("format_version") != 2 or pointer.get("snapshot_id") != published_snapshot:
        raise RuntimeError("El snapshot servido no coincide con la versión activa")
    data, manifest = hosted(worker, f"versions/{published_snapshot}.json")
    if (hashlib.sha256(data).hexdigest() != pointer.get("sha256")
            or manifest.get("snapshot_id") != published_snapshot or manifest.get("format_version") != 2):
        raise RuntimeError("El manifiesto servido no coincide con el puntero")
    if wrangler(worker, "deployments", "status")["id"] != current["id"]:
        raise RuntimeError("El despliegue cambió durante la comprobación")
    return (active, published_snapshot), (rollback, rollback_snapshot)


@dataclass(frozen=True)
class References:
    latest: str
    active: tuple[str, str]
    rollback: tuple[str, str]

    @property
    def snapshots(self):
        return {self.latest, self.active[1], self.rollback[1]}


class GoldRetention:
    def __init__(self, client, environment, catalog, export_job, legacy_versions):
        expected, self.worker, self.keep = POLICIES[environment]
        if catalog != expected:
            raise ValueError(f"{environment} exige el catálogo {expected}")
        if export_job <= 0:
            raise ValueError("Falta el job existente de exportación")
        self.client = client
        self.environment = environment
        self.catalog = catalog
        self.export_job = export_job
        self.legacy_versions = legacy_versions
        self.root = f"/Volumes/{catalog}/serving/snapshots"
        self.verified = {}

    def document(self, path):
        def download():
            with self.client.files.download(path).contents as stream:
                return read_json(stream)
        return retry_http(download)

    def ensure_idle_export(self):
        if next(iter(self.client.jobs.list_runs(job_id=self.export_job, active_only=True)), None) is not None:
            raise RuntimeError("Hay una exportación Gold activa o en cola")

    def verify_export_job(self):
        settings = self.client.jobs.get(self.export_job).settings
        exporters = [
            task.notebook_task for task in settings.tasks or []
            if task.notebook_task and task.notebook_task.notebook_path.endswith(("/export_gold", "/export_gold.ipynb"))
        ]
        if (len(exporters) != 1
                or (exporters[0].base_parameters or {}).get("catalog") != self.catalog):
            raise RuntimeError("El job configurado no exporta Gold del catálogo solicitado")

    def references(self):
        self.ensure_idle_export()
        latest_path = f"{self.root}/latest.json"
        latest_data, latest = self.document(latest_path)
        identifier = snapshot(latest.get("snapshot_id"))
        if (latest.get("format_version") != 1 or latest.get("catalog") != self.catalog
                or latest.get("schema") != "gold" or latest.get("status") != "ready"
                or latest.get("manifest") != f"{identifier}/manifest.json"):
            raise RuntimeError("latest.json no es una referencia Gold válida")
        active, rollback = web_references(self.worker, self.environment, self.legacy_versions)
        self.ensure_idle_export()
        if self.document(latest_path)[0] != latest_data:
            raise RuntimeError("latest.json cambió durante la comprobación")
        return References(identifier, active, rollback)

    def inventory(self, path):
        return retry_http(lambda: list(self.client.files.list_directory_contents(path)))

    def parquet_digest(self, path, size):
        def download():
            digest = hashlib.sha256()
            remaining = size
            with self.client.files.download(path).contents as stream:
                while chunk := stream.read(min(1024 * 1024, remaining + 1)):
                    remaining -= len(chunk)
                    if remaining < 0:
                        return None
                    digest.update(chunk)
            return digest.hexdigest() if remaining == 0 else None
        return retry_http(download)

    def valid_snapshot(self, identifier):
        path = f"{self.root}/{identifier}"
        try:
            data, manifest = self.document(f"{path}/manifest.json")
            tables = manifest["tables"]
            allowed = (TABLES, DEV_TABLES) if self.environment == "DEV" else (TABLES,)
            created = datetime.fromisoformat(manifest["created_at_utc"])
            if (manifest["format_version"] != 1 or manifest["catalog"] != self.catalog
                    or manifest["schema"] != "gold" or manifest["snapshot_id"] != identifier
                    or created.tzinfo is None
                    or created.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ") != identifier[:16]
                    or set(tables) not in allowed):
                return False
            entries = self.inventory(path)
            files = {entry.name: entry.file_size for entry in entries if not entry.is_directory}
            if (len(entries) != len(tables) + 1
                    or set(files) != {"manifest.json"} | {f"{table}.parquet" for table in tables}):
                return False
            for table, metadata in tables.items():
                name = f"{table}.parquet"
                if (metadata["file"] != name or type(metadata["size_bytes"]) is not int
                        or metadata["size_bytes"] <= 0 or files[name] != metadata["size_bytes"]
                        or not HASH.fullmatch(metadata["sha256"])
                        or any(type(metadata[field]) is not int or metadata[field] < 0
                               for field in ("rows", "delta_version"))):
                    return False
            if (manifest["total_rows"] != sum(item["rows"] for item in tables.values())
                    or manifest["total_bytes"] != sum(item["size_bytes"] for item in tables.values())):
                return False
            fingerprint = (
                hashlib.sha256(data).hexdigest(),
                sorted((entry.name, entry.file_size, entry.last_modified) for entry in entries),
            )
            if self.verified.get(identifier) == fingerprint:
                return True
            if not all(self.parquet_digest(f"{path}/{item['file']}", item["size_bytes"]) == item["sha256"]
                       for item in tables.values()):
                return False
            self.verified[identifier] = fingerprint
            return True
        except (NotFound, KeyError, TypeError, ValueError):
            return False

    def plan(self, refs):
        identifiers = sorted(snapshot(entry.name) for entry in self.inventory(self.root)
                             if entry.is_directory and SNAPSHOT.fullmatch(entry.name or ""))
        with ThreadPoolExecutor(max_workers=4) as pool:
            valid = {identifier for identifier, complete in
                     zip(identifiers, pool.map(self.valid_snapshot, identifiers), strict=True) if complete}
        if not refs.snapshots <= valid:
            raise RuntimeError("Uno o más snapshots protegidos faltan o están incompletos")
        retained = set(sorted(valid, reverse=True)[:self.keep]) | refs.snapshots
        # A concurrent export can only create a new directory. Never touch IDs
        # ahead of either already-committed pointer, even if a manifest appeared.
        cutoff = min(refs.latest, refs.active[1])
        eligible = sorted(identifier for identifier in valid - retained if identifier < cutoff)
        return {
            "catalog": self.catalog, "latest": refs.latest, "active": refs.active,
            "rollback": refs.rollback, "retained": sorted(valid - set(eligible)),
            "incomplete": sorted(set(identifiers) - valid), "candidates": eligible,
        }

    def run(self, execute=False, expected=None):
        self.verify_export_job()
        refs = self.references()
        report = self.plan(refs)
        print(json.dumps({"mode": "execute" if execute else "dry-run", **report}), flush=True)
        if expected is not None and report["candidates"] != sorted(expected):
            raise RuntimeError("Los candidatos han cambiado desde la simulación")
        if execute:
            for identifier in report["candidates"]:
                if self.references() != refs or identifier not in self.plan(refs)["candidates"]:
                    raise RuntimeError("Cambió el inventario o una referencia; se cancela la eliminación")
                self.ensure_idle_export()
                try:
                    retry_http(self.client.dbfs.delete, f"{self.root}/{identifier}", recursive=True)
                except NotFound:
                    pass
                if any(entry.name == identifier for entry in self.inventory(self.root)):
                    raise RuntimeError(f"No se confirmó la eliminación de {identifier}")
                print(json.dumps({"deleted": identifier}), flush=True)
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", required=True, choices=POLICIES)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--expect", action="append", type=snapshot)
    args = parser.parse_args()
    legacy = json.loads(os.environ.get("COC_GOLD_LEGACY_WORKER_SNAPSHOTS") or "{}")
    if not isinstance(legacy, dict):
        parser.error("Las referencias de versiones anteriores deben ser un objeto JSON")
    GoldRetention(workspace_client(), args.environment, os.environ["COC_DATABRICKS_CATALOG"],
                  int(os.environ["COC_DATABRICKS_DBT_JOB_ID"]), legacy).run(args.execute, args.expect)


if __name__ == "__main__":
    main()
