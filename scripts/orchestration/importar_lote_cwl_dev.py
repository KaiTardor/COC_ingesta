"""Verifica un ZIP de CWL y ejecuta Bronze y dbt en DEV."""

import argparse
import errno
import json
import re
import shutil
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile

from scripts.batches.ingestar_lote import FILES, inventory
from scripts.common.config import (
    BRONZE_JOB_ID, CATALOG, DBT_JOB_ID, EXPORT_ROOT, RAW_CATALOG,
)
from scripts.orchestration.ejecutar_bronze import process_batch
from scripts.orchestration.ejecutar_dbt import process_dbt
from scripts.orchestration.pipeline_state import validate_season

MANIFEST = "manifest_ingesta.json"


def verify_batch(folder, season, batch):
    manifest = json.loads((folder / MANIFEST).read_text(encoding="utf-8"))
    if manifest != inventory(folder, season, batch, "cwl"):
        raise ValueError("El lote CWL no coincide con su manifiesto")
    return manifest


def unpack_batch(archive_path, destination):
    with ZipFile(archive_path) as archive:
        members = archive.infolist()
        paths = [PurePosixPath(member.filename) for member in members]
        if len(paths) != len(FILES["cwl"]) + 1 or any(len(path.parts) != 3 for path in paths):
            raise ValueError("El ZIP debe contener un único lote CWL")

        season, batch = paths[0].parts[:2]
        validate_season(season)
        if not re.fullmatch(r"lote_[0-9]+", batch):
            raise ValueError("Número de lote inválido")

        expected = {
            f"{season}/{batch}/{name}" for name in (*FILES["cwl"], MANIFEST)
        }
        if {member.filename for member in members} != expected:
            raise ValueError("El ZIP contiene nombres o archivos inesperados")

        for member, path in zip(members, paths):
            with archive.open(member) as source, (destination / path.name).open("xb") as target:
                shutil.copyfileobj(source, target)

    return season, batch


def import_dev(archive_path, execute=False):
    if (CATALOG, RAW_CATALOG) != ("dev_coc", "dev_coc"):
        raise ValueError("La carga de prueba requiere los catálogos de DEV")
    if execute and not (BRONZE_JOB_ID and DBT_JOB_ID):
        raise ValueError("Configura los jobs de Bronze y dbt de DEV")

    # Stage beside the final path so the rename publishes the complete batch atomically.
    if execute:
        EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="cwl-dev-", dir=EXPORT_ROOT if execute else None) as temp:
        staging = Path(temp)
        season, batch = unpack_batch(archive_path, staging)
        manifest = verify_batch(staging, season, batch)
        print(f"Lote CWL verificado: {season}/{batch}")
        for filename, metadata in manifest["files"].items():
            print(f"{filename}: {metadata['rows']} filas")
        if not execute:
            print("Modo inspección. No se transferirán archivos a Databricks.")
            return

        destination = EXPORT_ROOT / season / batch
        destination.parent.mkdir(exist_ok=True)
        try:
            staging.rename(destination)
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                raise
            if verify_batch(destination, season, batch) != manifest:
                raise ValueError(f"El lote local {season}/{batch} ya existe con otro contenido") from error

    process_batch(season, batch, execute=True)
    process_dbt("cwl_monthly", execute=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    try:
        import_dev(args.archive, execute=args.execute)
    except (OSError, ValueError, BadZipFile) as error:
        parser.exit(1, f"Error de importación CWL: {error}\n")


if __name__ == "__main__":
    main()
