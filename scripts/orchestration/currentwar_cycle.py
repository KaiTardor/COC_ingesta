from scripts.orchestration.run_context import save_context

"""Orquestación recuperable de guerras normales detalladas."""

import argparse
import re
import subprocess
import sys

from time import sleep
from uuid import uuid4

from scripts.common.calendar import months_to_process

from scripts.common.config import (
    RUNS_ROOT,
    EXPORT_ROOT,
    LOCK_ROOT,
    MONTH_GRACE_DAYS,
)

from scripts.common.api import get_token

from scripts.common.files import (
    lock_root,
    read_json,
    write_json_atomically,
)

from scripts.batches.ingestar_lote import single_runner

from scripts.extraction.buscar_guerras_detalladas import (
    capture_clan,
)

from scripts.export.exportar_guerras_detalladas import (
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
    resume_run,
    fail_run,
    register_batch,
    extend_run_seasons,
)

from scripts.orchestration.run_context import (
    create_context,
    load_context,
    relative_data_path,
    resolve_data_path,
    published_batches,
    pending_batches,
)

from scripts.orchestration.recuperar_pipeline import (
    recover_cycle,
)

from scripts.orchestration.normal_wars_daily import (
    sync_tracking,
)


def start_cycle(months, clans):
    run_id = str(uuid4())

    root = RUNS_ROOT / run_id / "captures"

    create_context(
        run_id,
        "currentwar",
        months,
        root,
        clans=clans,
    )

    create_run(
        pipeline="currentwar",
        capture_root=relative_data_path(root),
        seasons=months,
        run_id=run_id,
    )

    print("Ciclo creado:", run_id)

    return run_id


def extract_cycle(context, delay=1):
    root = resolve_data_path(
        context["capture_root"]
    )

    coverage_dir = root / "_coverage"

    coverage_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    clans = context["clans"]

    remaining = [
        tag for tag in clans
        if not (
            coverage_dir / f"{tag[1:]}.json"
        ).is_file()
    ]

    print("Clanes previstos:", len(clans))
    print("Clanes pendientes:", len(remaining))

    if not remaining:
        return len(clans)

    token = get_token(interactive=False)

    with lock_root(root):
        for index, tag in enumerate(remaining, 1):

            coverage = capture_clan(
                root,
                tag,
                token,
            )

            write_json_atomically(
                coverage_dir / f"{tag[1:]}.json",
                [coverage],
            )

            print(
                f"[{index}/{len(remaining)}] "
                f"{tag} | "
                f"{coverage['status']} | "
                f"{coverage['war_state']} | "
                f"captura={coverage['saved']}",
                flush=True,
            )

            if coverage["status"] == "http_429":
                raise RuntimeError(
                    "Límite API alcanzado"
                )

            if index < len(remaining):
                sleep(delay)

    return len(clans)


def reconcile_seasons(context):
    root = resolve_data_path(
        context["capture_root"]
    )

    detected = {
        directory.name
        for directory in root.iterdir()
        if directory.is_dir()
        and re.fullmatch(
            r"\d{4}-(0[1-9]|1[0-2])",
            directory.name,
        )
    }

    seasons = extend_run_seasons(
        context["run_id"],
        detected | set(context["seasons"]),
    )

    context["seasons"] = seasons

    save_context(context)

    return context


def export_cycle(context):
    run_id = context["run_id"]

    root = resolve_data_path(
        context["capture_root"]
    )

    with single_runner():
        with lock_root(root):

            published = published_batches(run_id)

            for folder in published:
                register_batch(run_id, folder)

            for month in context["seasons"]:
                if any(
                    folder.parent.name == month
                    for folder in published
                ):
                    print(f"Lote ya publicado: {month}")
                    continue


                if not (root / month).is_dir():
                    continue

                folder = exportar(
                    root,
                    month,
                    None,
                    EXPORT_ROOT,
                    run_id=run_id,
                )

                if folder is not None:
                    register_batch(
                        run_id,
                        folder,
                    )

            if pending_batches(run_id):
                raise RuntimeError(
                    "Existen reservas sin publicar"
                )

    batches = get_batches(run_id)

    print("Lotes asociados:", len(batches))

    return batches


def update_tracking(context):
    root = resolve_data_path(
        context["capture_root"]
    )

    subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.tracking.actualizar_tracking",
            "--endpoint",
            "currentwar",
            "--root",
            str(root),
            "--execute",
        ],
        check=True,
        stdout=sys.stderr,
    )


def process_cycle(
    run_id,
    retry_failed=False,
    delay=1,
):
    run = get_run(run_id)

    if run["status"] == "SUCCESS":
        return

    if run["pipeline"] != "currentwar":
        raise RuntimeError(
            "El ciclo pendiente pertenece a otro pipeline"
        )

    context = load_context(run_id)

    if run["stage"] == "STARTED":
        context["seasons"] = sorted(
            set(context["seasons"]) | set(run["seasons"])
        )

    if (
        context["pipeline"] != run["pipeline"]
        or context["seasons"] != run["seasons"]
        or context["capture_root"] != run["capture_root"]
    ):
        raise RuntimeError("Contexto incoherente")

    resume_run(run_id)

    error_stage = "EXTRACTION"

    try:
        if get_run(run_id)["stage"] == "STARTED":

            count = extract_cycle(
                context,
                delay,
            )

            context = reconcile_seasons(context)

            advance_run(
                run_id,
                "EXTRACTED",
                clans_queried=count,
            )

        error_stage = "EXPORT"

        if get_run(run_id)["stage"] == "EXTRACTED":

            export_cycle(context)

            advance_run(
                run_id,
                "EXPORTED",
            )

    except Exception as error:
        fail_run(
            run_id,
            error_stage,
            str(error),
        )

        raise

    recover_cycle(
        run_id,
        retry_failed=retry_failed,
    )

    try:
        if get_run(run_id)["stage"] == "DBT_BUILT":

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
            "TRACKING",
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
        "--delay",
        type=float,
        default=1,
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    parser.add_argument(
        "--retry-failed",
        action="store_true",
    )

    args = parser.parse_args()

    try:
        if args.max_clans < 0 or args.delay < 0:
            raise ValueError("Argumentos no válidos")

        with lock_root(LOCK_ROOT / "pipeline"):

            runs = pending_runs()

            if len(runs) > 1:
                raise RuntimeError(
                    "Existe más de un ciclo pendiente"
                )

            if runs:
                run = runs[0]

                print("Ciclo pendiente:", run["run_id"])
                print("Pipeline:", run["pipeline"])
                print("Etapa:", run["stage"])

                if args.execute:
                    process_cycle(
                        run["run_id"],
                        retry_failed=args.retry_failed,
                        delay=args.delay,
                    )

                return

            months = months_to_process(
                grace_days=MONTH_GRACE_DAYS
            )

            clans = pending_clans(
                "currentwar",
                limit=args.max_clans,
            )

            print("Temporadas:", ", ".join(months))
            print("Clanes pendientes:", len(clans))

            for tag in clans[:10]:
                print(tag)

            if not args.execute:
                print("Modo inspección.")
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
                delay=args.delay,
            )

    except Exception as error:
        parser.exit(
            1,
            f"Ciclo detenido: {error}\n",
        )


if __name__ == "__main__":
    main()
