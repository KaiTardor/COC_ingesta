"""Recuperación de ciclos de ingesta previamente registrados."""

import argparse
import hashlib
import json


from scripts.common.config import (
    CATALOG,
    EXPORT_ROOT,
    LOCK_ROOT,
)

from scripts.common.databricks import execute_sql
from scripts.common.files import lock_root

from scripts.batches.ingestar_lote import (
    inventory,
    upload_batch,
    single_runner,
)

from scripts.orchestration.pipeline_state import (
    literal,
    expire_run,
    get_run,
    get_batch,
    get_batches,
    pending_runs,
    advance_batch,
    advance_run,
    resume_run,
    fail_run,
)

from scripts.orchestration.pipeline_jobs import (
    execute_bronze,
    execute_dbt,
)


def validate_local_batch(record):
    season = record["season"]
    batch = record["batch"]
    kind = record["kind"]

    folder = EXPORT_ROOT / season / batch

    manifest_path = folder / "manifest_ingesta.json"

    raw = manifest_path.read_bytes()
    manifest = json.loads(raw)

    digest = hashlib.sha256(raw).hexdigest()

    if digest != record["manifest_sha256"]:
        raise RuntimeError(
            f"El manifiesto de {batch} ha cambiado"
        )

    expected = inventory(
        folder,
        season,
        batch,
        kind,
    )

    if manifest != expected:
        raise RuntimeError(
            f"El contenido de {batch} ha cambiado"
        )

    return folder, manifest


def bronze_verified(manifest):
    season = manifest["season"]
    batch = manifest["batch"]
    kind = manifest["kind"]

    rows = execute_sql(f"""
        select
            file_name,
            sha256,
            rows_expected,
            rows_loaded,
            status,
            kind
        from {CATALOG}.bronze.coc_load_files
        where season = {literal(season)}
            and batch = {literal(batch)}
    """)

    if len(rows) != len(manifest["files"]):
        return False

    registered = {}

    for name, sha, expected, loaded, status, row_kind in rows:
        if name in registered:
            raise RuntimeError(
                f"Fichero duplicado en Bronze: {name}"
            )

        registered[name] = (
            sha,
            expected,
            loaded,
            status,
            row_kind,
        )

    for name, file in manifest["files"].items():
        if name not in registered:
            return False

        sha, expected, loaded, status, row_kind = (
            registered[name]
        )

        if sha != file["sha256"]:
            raise RuntimeError(
                f"SHA-256 incompatible: {name}"
            )

        if row_kind != kind:
            raise RuntimeError(
                f"Tipo de fichero incompatible: {name}"
            )

        if int(expected) != file["rows"]:
            raise RuntimeError(
                f"Recuento esperado incompatible: {name}"
            )

        if (
            status != "LOADED"
            or loaded is None
            or int(loaded) != file["rows"]
        ):
            return False

    return True


def recover_batch(
    record,
    retry_failed=False,
):
    season = record["season"]
    batch = record["batch"]

    print(f"\n=== {season}/{batch} ===")

    if record["stage"] in {
        "BRONZE_LOADED",
        "DBT_BUILT",
    }:
        print("Bronze ya completado.")
        return

    with single_runner():
        folder, manifest = validate_local_batch(record)

        if record["stage"] == "CLOSED":
            upload_batch(folder, manifest)

            advance_batch(
                season,
                batch,
                "UPLOADED",
            )

        record = get_batch(season, batch)

        if record["stage"] == "UPLOADED":

            # Puede haberse completado Bronze antes de
            # persistir el nuevo estado operacional.
            if not bronze_verified(manifest):
                execute_bronze(
                    season,
                    batch,
                    retry_failed=retry_failed,
                )

            if not bronze_verified(manifest):
                raise RuntimeError(
                    f"Bronze no verificado: {batch}"
                )

            from scripts.common.remote_export_index import (
                enabled,
                index_batch,
            )

            if enabled():
                index_batch(folder, manifest)

            advance_batch(
                season,
                batch,
                "BRONZE_LOADED",
            )

    print("Bronze verificado correctamente.")


def recover_cycle(
    run_id,
    retry_failed=False,
):
    run = get_run(run_id)

    if run["status"] == "SUCCESS":
        print("Ciclo ya completado.")
        return

    if run["stage"] in {"STARTED", "EXTRACTED"}:
        raise RuntimeError(
            "La recuperación de extracción y exportación "
            "todavía no está implementada"
        )

    resume_run(run_id)

    error_stage = "BRONZE"

    try:
        run = get_run(run_id)

        if run["stage"] == "EXPORTED":
            batches = get_batches(run_id)

            print("Lotes registrados:", len(batches))

            for record in batches:
                recover_batch(
                    record,
                    retry_failed=retry_failed,
                )

            batches = get_batches(run_id)

            if any(
                batch["stage"] not in {
                    "BRONZE_LOADED",
                    "DBT_BUILT",
                }
                for batch in batches
            ):
                raise RuntimeError(
                    "Existen lotes pendientes de Bronze"
                )

            advance_run(
                run_id,
                "BRONZE_LOADED",
            )


        error_stage = "DBT"

        run = get_run(run_id)

        if run["stage"] == "BRONZE_LOADED":
            batches = get_batches(run_id)

            if batches:
                execute_dbt(
                    run_id,
                    retry_failed=retry_failed,
                )

                for batch in batches:
                    advance_batch(
                        batch["season"],
                        batch["batch"],
                        "DBT_BUILT",
                    )

            else:
                print(
                    "Ciclo sin lotes. "
                    "Se omiten Bronze y dbt."
                )

            advance_run(
                run_id,
                "DBT_BUILT",
            )

        print("\nTransformaciones completadas.")

        print(
            "El ciclo queda en DBT_BUILT, "
            "pendiente de actualizar tracking."
        )

    except Exception as error:
        fail_run(
            run_id,
            error_stage,
            str(error),
        )

        raise


def inspect_pending():
    runs = pending_runs()

    print("Ciclos pendientes:", len(runs))

    for run in runs:
        print(
            run["run_id"],
            run["pipeline"],
            run["stage"],
            run["status"],
        )

        for batch in get_batches(run["run_id"]):
            print(
                "  ",
                batch["season"],
                batch["batch"],
                batch["stage"],
            )

    return runs


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument("--run-id")

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    parser.add_argument(
        "--retry-failed",
        action="store_true",
    )

    parser.add_argument(
        "--expire-run-id",
        help=(
            "Escalado manual: marca EXPIRED un ciclo atascado tras "
            "EXPORTED. La fila y sus lotes se conservan y el ciclo "
            "puede repararse después con --run-id."
        ),
    )

    parser.add_argument(
        "--reason",
        help="Motivo del escalado manual (obligatorio con --expire-run-id)",
    )

    args = parser.parse_args()

    try:
        if args.expire_run_id:
            if not args.execute or not args.reason:
                parser.error(
                    "--expire-run-id requiere --execute y --reason"
                )

            run = get_run(args.expire_run_id)

            if run["status"] == "SUCCESS":
                parser.error("El ciclo ya está completado")

            if run["stage"] in {"STARTED", "EXTRACTED"}:
                parser.error(
                    "Un ciclo en STARTED/EXTRACTED caduca automáticamente "
                    "por intentos o fecha límite"
                )

            print(
                "Escalado manual del ciclo:",
                args.expire_run_id,
                "etapa:",
                run["stage"],
            )
            print(
                "La fila y sus lotes se conservan; "
                "repara con --run-id y --execute."
            )

            expire_run(
                args.expire_run_id,
                "MANUAL",
                args.reason,
            )

            print("Ciclo marcado EXPIRED.")
            return


        if not args.execute:
            inspect_pending()

            print(
                "Modo inspección. "
                "No se ha modificado Databricks."
            )

            return

        with lock_root(LOCK_ROOT / "pipeline"):

            if args.run_id:
                run_id = args.run_id

            else:
                runs = pending_runs()

                if not runs:
                    print("No hay ciclos pendientes.")
                    return

                if len(runs) != 1:
                    raise RuntimeError(
                        "Existe más de un ciclo pendiente"
                    )

                run_id = runs[0]["run_id"]

            recover_cycle(
                run_id,
                retry_failed=args.retry_failed,
            )

    except Exception as error:
        parser.exit(
            1,
            f"Recuperación detenida: {error}\n",
        )


if __name__ == "__main__":
    main()
