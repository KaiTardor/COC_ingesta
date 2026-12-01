"""Transfiere un lote cerrado y ejecuta su ingesta Bronze."""

import argparse
import json

from scripts.common.config import (
    CATALOG,
    RAW_CATALOG,
    EXPORT_ROOT,
    BRONZE_JOB_ID,
    JOB_TIMEOUT_MINUTES,
)

from scripts.common.databricks import run_job

from scripts.batches.ingestar_lote import (
    inventory,
    upload_batch,
    single_runner,
)


def process_batch(season, batch, execute=False):
    folder = EXPORT_ROOT / season / batch

    manifest_path = folder / "manifest_ingesta.json"

    if not manifest_path.is_file():
        raise ValueError(
            f"No existe un manifiesto cerrado: {manifest_path}"
        )

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    kind = manifest["kind"]

    expected = inventory(
        folder,
        season,
        batch,
        kind,
    )

    if manifest != expected:
        raise ValueError(
            "El contenido no coincide con el manifiesto"
        )

    print("Catálogo:", CATALOG)
    print("Temporada:", season)
    print("Lote:", batch)
    print("Tipo:", kind)

    print(
        "Registros:",
        sum(
            file["rows"]
            for file in manifest["files"].values()
        ),
    )

    print("Job Bronze:", BRONZE_JOB_ID)

    if not execute:
        print(
            "Modo inspección. "
            "No se han transferido datos "
            "ni ejecutado jobs."
        )
        return

    if not BRONZE_JOB_ID:
        raise ValueError(
            "Falta COC_DATABRICKS_BRONZE_JOB_ID"
        )

    parameters = {
        "catalog": CATALOG,
        "raw_catalog": RAW_CATALOG,
        "season": season,
        "batch": batch,
    }

    with single_runner():
        upload_batch(folder, manifest)

        run = run_job(
            BRONZE_JOB_ID,
            parameters=parameters,
            timeout_minutes=JOB_TIMEOUT_MINUTES,
        )

    return run


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--season",
        required=True,
    )

    parser.add_argument(
        "--batch",
        required=True,
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    args = parser.parse_args()

    try:
        process_batch(
            args.season,
            args.batch,
            execute=args.execute,
        )

    except Exception as error:
        parser.exit(
            1,
            f"Error procesando Bronze: {error}\n",
        )


if __name__ == "__main__":
    main()
