"""Orquestación recuperable del ciclo diario de guerras normales."""

import argparse
import subprocess
import sys

from uuid import uuid4

from scripts.orchestration.checkpoints import checkpoint

from scripts.common.calendar import months_to_process

from scripts.common.config import (
    MONTH_GRACE_DAYS,
    RUNS_ROOT,
    EXPORT_ROOT,
    LOCK_ROOT,
)

from scripts.common.api import get_token

from scripts.common.files import (
    lock_root,
    read_json,
)

from scripts.batches.ingestar_lote import single_runner

from scripts.extraction.buscar_guerras_normales import (
    collect_automatic,
)

from scripts.export.exportar_warlog_incremental import (
    exportar,
)

from scripts.tracking.gestionar_tracking import (
    pending_clans,
)

from scripts.orchestration.pipeline_state import (
    create_run,
    get_run,
    get_batches,
    pending_runs,
    advance_run,
    fail_run,
    resume_run,
    register_batch,
)

from scripts.orchestration.run_context import (
    create_context,
    load_context,
    resolve_data_path,
    relative_data_path,
    published_batches,
    pending_batches,
)

from scripts.orchestration.recuperar_pipeline import (
    recover_cycle,
)


def start_cycle(months, clans):
    run_id = str(uuid4())

    capture_root = (
        RUNS_ROOT / run_id / "captures"
    )

    create_context(
        run_id,
        "warlog",
        months,
        capture_root,
        clans=clans,
    )

    create_run(
        pipeline="warlog",
        capture_root=relative_data_path(capture_root),
        seasons=months,
        run_id=run_id,
    )

    print(f"Ciclo creado: {run_id}")

    return run_id


def clan_captured(root, months, tag):
    timestamps = set()

    for month in months:
        directory = root / month

        snapshot_path = (
            directory / "clanes" / f"{tag[1:]}.json"
        )

        attempt_path = (
            directory / "intentos" / f"{tag[1:]}.json"
        )

        if not (
            snapshot_path.is_file()
            and attempt_path.is_file()
        ):
            return False

        snapshot = read_json(snapshot_path)
        attempt = read_json(attempt_path)

        for record in (snapshot, attempt):
            coverage = record["coverage"]

            if (
                coverage["clan_tag"] != tag
                or coverage["month"] != month
            ):
                raise RuntimeError(
                    "Captura incompatible con el ciclo"
                )

        timestamp = attempt["fetched_at_utc"]

        if snapshot["fetched_at_utc"] != timestamp:
            return False

        timestamps.add(timestamp)

    return len(timestamps) == 1


def extract_cycle(context, stop_after=None):
    root = resolve_data_path(
        context["capture_root"]
    )

    months = context["seasons"]
    clans = context["clans"]

    remaining = [
        tag for tag in clans
        if not clan_captured(root, months, tag)
    ]

    print("Clanes previstos:", len(clans))
    print("Clanes pendientes:", len(remaining))

    if not remaining:
        return len(clans)

    token = get_token(interactive=False)

    for index, tag in enumerate(remaining, 1):
        print(
            f"\nExtracción {index}/{len(remaining)}: {tag}"
        )

        collect_automatic(
            root,
            months,
            [tag],
            token,
        )

        if not clan_captured(root, months, tag):
            raise RuntimeError(
                f"Captura incompleta: {tag}"
            )

        attempt = read_json(
            root
            / months[0]
            / "intentos"
            / f"{tag[1:]}.json"
        )

        if attempt["coverage"]["status"] == "http_429":
            raise RuntimeError(
                "Límite de peticiones API alcanzado"
            )

        if index == 2:
            checkpoint(
                "PARTIAL_EXTRACTION",
                stop_after,
            )

    return len(clans)


def export_cycle(context, stop_after=None):
    run_id = context["run_id"]

    root = resolve_data_path(
        context["capture_root"]
    )

    with single_runner():

        # Recuperar lotes publicados antes de una interrupción.
        for folder in published_batches(run_id):
            register_batch(run_id, folder)

        for month in context["seasons"]:
            directory = root / month

            if not (directory / "manifest.json").is_file():
                if context["clans"]:
                    raise RuntimeError(
                        f"No hay capturas de {month}"
                    )

                continue

            with lock_root(directory):
                folder = exportar(
                    directory,
                    month,
                    EXPORT_ROOT,
                    run_id=run_id,
                )

            if folder is not None:
                checkpoint(
                    "BATCH_PUBLISHED",
                    stop_after,
                )

                register_batch(
                    run_id,
                    folder,
                )

        if pending_batches(run_id):
            raise RuntimeError(
                "Existen reservas de lote sin publicar"
            )

    batches = get_batches(run_id)

    print("Lotes asociados al ciclo:", len(batches))

    return batches


def update_tracking(context):
    if not context["clans"]:
        print("No hay intentos de consulta.")
        return

    root = resolve_data_path(
        context["capture_root"]
    )

    command = [
        sys.executable,
        "-m",
        "scripts.tracking.actualizar_tracking",
        "--endpoint",
        "warlog",
        "--root",
        str(root),
        "--execute",
    ]

    for month in context["seasons"]:
        command.extend(["--month", month])

    subprocess.run(
        command,
        check=True,
    )


def sync_tracking():
    subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.tracking.sincronizar_tracking",
            "--execute",
        ],
        check=True,
    )


def process_cycle(
    run_id,
    retry_failed=False,
    stop_after=None,
):
    run = get_run(run_id)

    if run["status"] == "SUCCESS":
        print("Ciclo ya completado.")
        return

    if run["pipeline"] != "warlog":
        raise RuntimeError(
            "El ciclo pendiente no pertenece a warlog"
        )

    context = load_context(run_id)

    if (
        context["pipeline"] != run["pipeline"]
        or context["seasons"] != run["seasons"]
        or context["capture_root"] != run["capture_root"]
    ):
        raise RuntimeError(
            "Contexto local y estado operacional incoherentes"
        )

    resume_run(run_id)

    error_stage = "EXTRACTION"

    try:
        run = get_run(run_id)

        if run["stage"] == "STARTED":
            count = extract_cycle(context, stop_after)

            advance_run(
                run_id,
                "EXTRACTED",
                clans_queried=count,
            )

            checkpoint("EXTRACTED", stop_after)

        error_stage = "EXPORT"

        run = get_run(run_id)

        if run["stage"] == "EXTRACTED":
            export_cycle(context, stop_after)

            advance_run(
                run_id,
                "EXPORTED",
            )

            checkpoint("EXPORTED", stop_after)

    except Exception as error:
        fail_run(
            run_id,
            error_stage,
            str(error),
        )

        raise

    # Este módulo ya registra sus propios errores.
    recover_cycle(
        run_id,
        retry_failed=retry_failed,
        stop_after=stop_after,
    )

    checkpoint("DBT_BUILT", stop_after)

    error_stage = "TRACKING"

    try:
        run = get_run(run_id)

        if run["stage"] == "DBT_BUILT":
            update_tracking(context)

            if get_batches(run_id):
                sync_tracking()

            advance_run(
                run_id,
                "COMPLETED",
            )

    except Exception as error:
        fail_run(
            run_id,
            error_stage,
            str(error),
        )

        raise

    print(f"\nCiclo completado: {run_id}")


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--max-clans",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    parser.add_argument(
        "--retry-failed",
        action="store_true",
    )

    parser.add_argument(
        "--stop-after",
        choices=[
            "PARTIAL_EXTRACTION",
            "BATCH_PUBLISHED",
            "BRONZE_SUBMITTED",
            "EXTRACTED",
            "EXPORTED",
            "BRONZE_LOADED",
            "DBT_BUILT",
        ],
        help="Interrupción controlada para pruebas",
    )

    args = parser.parse_args()

    try:
        if args.max_clans < 0:
            raise ValueError(
                "--max-clans debe ser >= 0"
            )

        with lock_root(LOCK_ROOT / "pipeline"):

            runs = pending_runs()

            if len(runs) > 1:
                raise RuntimeError(
                    "Existe más de un ciclo pendiente"
                )

            if runs:
                run = runs[0]

                print(
                    "Ciclo pendiente:",
                    run["run_id"],
                )

                print("Pipeline:", run["pipeline"])
                print("Etapa:", run["stage"])
                print("Estado:", run["status"])

                if args.execute:
                    process_cycle(
                        run["run_id"],
                        retry_failed=args.retry_failed,
                        stop_after=args.stop_after,
                    )

                else:
                    print("Modo inspección.")

                return

            months = months_to_process(
                grace_days=MONTH_GRACE_DAYS
            )

            clans = pending_clans(
                "warlog",
                limit=args.max_clans,
            )

            print("Temporadas:", ", ".join(months))
            print("Clanes pendientes:", len(clans))

            for tag in clans[:10]:
                print(tag)

            if not args.execute:
                print(
                    "Modo inspección. "
                    "No se ha iniciado ningún ciclo."
                )
                return

            if not clans:
                print("No hay clanes pendientes.")
                return

            run_id = start_cycle(
                months,
                clans,
            )

            process_cycle(
                run_id,
                retry_failed=args.retry_failed,
                stop_after=args.stop_after,
            )

    except Exception as error:
        parser.exit(
            1,
            f"Ciclo detenido: {error}\n",
        )


if __name__ == "__main__":
    main()
