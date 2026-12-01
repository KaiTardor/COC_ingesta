"""Valida, cierra y transfiere lotes de Clash of Clans a Databricks."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import tempfile
from contextlib import contextmanager
from pathlib import Path
from scripts.common.config import RAW_CATALOG, LOCK_ROOT

FILES = {
    "cwl": {
        "groups.ndjson": "cwl_groups_raw",
        "wars.ndjson": "cwl_wars_raw",
    },
    "normales": {
        "guerras_normales.ndjson": "normal_wars_raw",
        "normal_war_coverage.ndjson": "normal_war_coverage_raw",
    },
    "normal_details": {
        "normal_war_details.ndjson": "normal_war_details_raw",
    },
}


def inventory(folder, season, batch, kind):
    files = {}

    for name in FILES[kind]:
        digest = hashlib.sha256()
        rows = 0

        with (folder / name).open("rb") as stream:
            for number, line in enumerate(stream, 1):
                digest.update(line)

                if not line.strip():
                    continue

                record = json.loads(line)

                if record["season"] != season:
                    raise ValueError(
                        f"{name}, línea {number}: temporada inesperada"
                    )

                rows += 1

        files[name] = {
            "sha256": digest.hexdigest(),
            "rows": rows,
        }

    return {
        "season": season,
        "batch": batch,
        "kind": kind,
        "files": files,
    }


@contextmanager
def single_runner():
    LOCK_ROOT.mkdir(parents=True, exist_ok=True)

    with (LOCK_ROOT / "ingestion.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)

        try:
            yield

        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def local_sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def remote_sha256(client, path):
    from databricks.sdk.errors import NotFound

    digest = hashlib.sha256()

    try:
        with client.files.download(path).contents as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)

    except NotFound:
        return None

    return digest.hexdigest()


def upload_file(client, source, destination, expected_hash):
    with tempfile.TemporaryDirectory() as temp:
        snapshot = Path(temp) / source.name
        shutil.copyfile(source, snapshot)

        if local_sha256(snapshot) != expected_hash:
            raise ValueError(f"El fichero local cambió: {source}")

        previous_hash = remote_sha256(client, destination)

        if previous_hash is not None:
            if previous_hash != expected_hash:
                raise ValueError(
                    f"Conflicto con el fichero remoto: {destination}"
                )

            print(f"Ya transferido: {destination}", flush=True)
            return

        client.files.upload_from(
            destination,
            str(snapshot),
            overwrite=False,
        )

        uploaded_hash = remote_sha256(client, destination)

        if uploaded_hash != expected_hash:
            raise ValueError(
                f"Error de integridad remota: {destination}"
            )

        print(f"Transferido y verificado: {destination}", flush=True)


def upload_batch(folder, manifest):
    from databricks.sdk import WorkspaceClient

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", RAW_CATALOG):
        raise ValueError("Nombre de catálogo no válido")

    client = WorkspaceClient()

    season = manifest["season"]
    batch = manifest["batch"]
    root = f"/Volumes/{RAW_CATALOG}/landing/raw_files"

    season_path = f"{root}/{season}"
    batch_path = f"{season_path}/{batch}"

    client.files.create_directory(season_path)
    client.files.create_directory(batch_path)

    manifest_path = folder / "manifest_ingesta.json"
    manifest_hash = local_sha256(manifest_path)
    remote_manifest = f"{batch_path}/manifest_ingesta.json"

    previous_manifest_hash = remote_sha256(client, remote_manifest)

    if (
        previous_manifest_hash is not None
        and previous_manifest_hash != manifest_hash
    ):
        raise ValueError(f"Conflicto con el manifiesto remoto: {batch_path}")

    for name, metadata in manifest["files"].items():
        upload_file(
            client,
            folder / name,
            f"{batch_path}/{name}",
            metadata["sha256"],
        )

    # El manifiesto se publica después de verificar los datos.
    upload_file(
        client,
        manifest_path,
        remote_manifest,
        manifest_hash,
    )

    print(f"Lote disponible en Landing: {batch_path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "action",
        choices=["cerrar", "verificar", "subir"],
    )

    parser.add_argument("folder", type=Path)
    parser.add_argument("season")
    parser.add_argument("batch")
    parser.add_argument("kind", choices=FILES)

    args = parser.parse_args()

    if not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", args.season):
        parser.error("La temporada debe tener formato AAAA-MM")

    if not re.fullmatch(r"lote_[0-9]+", args.batch):
        parser.error("El identificador debe seguir el formato lote_002")

    with single_runner():
        folder = args.folder.resolve()
        path = folder / "manifest_ingesta.json"

        manifest = inventory(
            folder,
            args.season,
            args.batch,
            args.kind,
        )

        if args.action == "cerrar" and not path.exists():
            with tempfile.NamedTemporaryFile(
                "w",
                dir=folder,
                delete=False,
                encoding="utf-8",
            ) as stream:
                json.dump(manifest, stream, indent=2)

            os.replace(stream.name, path)

        if not path.exists():
            raise ValueError("El lote todavía no está cerrado")

        if json.loads(path.read_text(encoding="utf-8")) != manifest:
            raise ValueError("El contenido difiere del manifiesto cerrado")

        print(json.dumps(manifest, indent=2))

        if args.action == "subir":
            upload_batch(folder, manifest)


if __name__ == "__main__":
    main()