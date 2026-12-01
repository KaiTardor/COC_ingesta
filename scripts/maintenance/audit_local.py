"""Auditoría de lotes locales antes de su eliminación."""

import hashlib

from scripts.common.config import CATALOG, EXPORT_ROOT

from scripts.common.databricks import (
    execute_sql,
    workspace_client,
    retry_http,
)

from scripts.common.remote_storage import RAW_ROOT
from scripts.common.files import read_json
from scripts.batches.ingestar_lote import inventory


def remote_hash(path):

    def calculate():
        digest = hashlib.sha256()

        with workspace_client().files.download(
            path
        ).contents as stream:

            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)

        return digest.hexdigest()

    return retry_http(calculate)


def main():

    rows = execute_sql(f"""
        select
            season,
            batch,
            file_name,
            sha256,
            rows_expected,
            rows_loaded,
            status
        from {CATALOG}.bronze.coc_load_files
    """)

    ledger = {}

    for season, batch, name, sha, expected, loaded, status in rows:

        key = (season, batch, name)

        if key in ledger:
            raise RuntimeError(
                f"Registro duplicado: {key}"
            )

        ledger[key] = (
            sha,
            expected,
            loaded,
            status,
        )

    safe = []
    pending = []
    total_bytes = 0

    for folder in sorted(EXPORT_ROOT.glob("*/lote_*")):

        if not folder.is_dir():
            continue

        season = folder.parent.name
        batch = folder.name

        try:

            manifest = read_json(
                folder / "manifest_ingesta.json"
            )

            expected = inventory(
                folder,
                season,
                batch,
                manifest["kind"],
            )

            assert manifest == expected, (
                "Manifiesto local incoherente"
            )

            for filename, metadata in manifest["files"].items():

                key = (season, batch, filename)

                assert key in ledger, (
                    f"Archivo no registrado: {filename}"
                )

                sha, expected_rows, loaded_rows, status = (
                    ledger[key]
                )

                assert status == "LOADED"
                assert int(expected_rows) == int(loaded_rows)
                assert int(loaded_rows) == int(metadata["rows"])
                assert sha == metadata["sha256"]

                destination = (
                    f"{RAW_ROOT}/{season}/"
                    f"{batch}/{filename}"
                )

                assert remote_hash(destination) == sha, (
                    f"Hash remoto diferente: {filename}"
                )

            size = sum(
                path.stat().st_size
                for path in folder.rglob("*")
                if path.is_file()
            )

            total_bytes += size
            safe.append(folder)

            print(
                f"OK | {season}/{batch} | "
                f"{size / 1024**2:.2f} MB",
                flush=True,
            )

        except Exception as error:

            pending.append(folder)

            print(
                f"CONSERVAR | {season}/{batch} | {error}",
                flush=True,
            )

    print("\n=== RESUMEN ===")

    print("Lotes verificados:", len(safe))
    print("Lotes pendientes:", len(pending))

    print(
        f"Espacio de lotes verificados: "
        f"{total_bytes / 1024**2:.2f} MB"
    )

    for folder in pending:
        print("Conservar:", folder)

    print("\nAuditoría completada. No se ha eliminado nada.")


if __name__ == "__main__":
    main()
