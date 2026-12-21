from scripts.orchestration.run_context import save_context

"""Orquestación recuperable de las temporadas CWL."""

import argparse
import hashlib
import json
import subprocess
import sys

from uuid import uuid4
from pathlib import Path

from scripts.common.calendar import current_month

from scripts.common.config import (
    CWL_ROOT,
    EXPORT_ROOT,
    RUNS_ROOT,
    LOCK_ROOT,
)

from scripts.common.files import (
    lock_root,
    read_json,
    write_json_atomically,
)

from scripts.batches.ingestar_lote import single_runner

from scripts.export.export_cwl import export

from scripts.orchestration.pipeline_state import (
    create_run,
    get_run,
    get_batches,
    pending_runs,
    advance_run,
    resume_run,
    fail_run,
    register_batch,
    validate_season,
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


def start_cycle(month, root, previous, mode, budget, cap):
    run_id = str(uuid4())

    from scripts.common.remote_storage import enabled

    if enabled():
        root = RUNS_ROOT / run_id / "captures"
        previous = None

    clans = []

    if mode == "track":
        from scripts.tracking.gestionar_tracking import (
            cwl_tracked_clans,
        )

        clans = cwl_tracked_clans()

        print("Semillas CWL monitorizadas:", len(clans))

    context = create_context(
        run_id,
        "cwl",
        [month],
        root,
        clans=clans,
    )

    context["cwl_options"] = {
        "previous": (
            relative_data_path(previous)
            if previous is not None
            else None
        ),
        "mode": mode,
        "budget": budget,
        "cap": cap,
    }

    save_context(context)

    create_run(
        pipeline="cwl",
        capture_root=context["capture_root"],
        seasons=[month],
        run_id=run_id,
    )

    print("Ciclo creado:", run_id)

    return run_id


def extract_cycle(context):
    if context.get("cwl_recovery_requests"):
        from scripts.orchestration import cwl_recovery

        return cwl_recovery.extract(context)

    root = resolve_data_path(
        context["capture_root"]
    )

    month = context["seasons"][0]
    options = context["cwl_options"]

    command = [
        sys.executable,
        "-m",
        "scripts.extraction.cwl_collect",
        "discover" if options["mode"] == "track"
        else options["mode"],
        "--season",
        month,
        "--root",
        str(root),
        "--max-requests",
        str(options["budget"]),
        "--max-per-division",
        str(options["cap"]),
    ]

    if options["mode"] == "track":
        seeds = (
            RUNS_ROOT
            / context["run_id"]
            / "tracked_seeds.txt"
        )

        seeds.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        seeds.write_text(
            "\n".join(context["clans"]),
            encoding="utf-8",
        )

        command.extend([
            "--seed-file", str(seeds),
            "--search-pages", "0",
            "--retry-unavailable",
        ])

        print(
            "Semillas CWL del ciclo:",
            len(context["clans"]),
        )

    elif options["mode"] == "discover":
        command.extend([
            "--search-pages", "10",
            "--min-members", "15",
            "--retry-unavailable",
        ])

        if options["previous"]:
            command.extend([
                "--previous",
                str(resolve_data_path(
                    options["previous"]
                )),
            ])

    subprocess.run(
        command,
        check=True,
        stdout=sys.stderr,
    )


def capture_fingerprint(root):
    manifest_path = root / "manifest.json"
    index_path = root / "guerras_index.json"

    if not (
        manifest_path.is_file()
        and index_path.is_file()
    ):
        return None

    manifest = read_json(manifest_path)
    index = read_json(index_path)

    observations = []
    finished_count = 0

    for group_id, group in sorted(
        manifest["groups"].items()
    ):
        slug = group.get("division_slug")

        if not slug:
            continue

        league_id = group.get("league_id")

        if league_id and group.get("group_folder"):
            folder = (
                root
                / str(league_id)
                / group["group_folder"]
            )
        else:
            folder = root / slug / group_id

        group_file = folder / "league_group.json"

        observations.append([
            "group",
            group_id,
            group.get("division_name"),
            league_id or manifest.get(
                "league_ids_by_name", {}
            ).get(group["division_name"]),
            group_file.relative_to(root).as_posix(),
            read_json(group_file),
        ])

        for tag in sorted(group["wars"]):
            entry = index["wars"].get(tag)

            if not entry or not entry["finished"]:
                continue

            path = (
                folder
                / "guerras"
                / f"{tag.lstrip('#')}.json"
            )

            observations.append([
                "war",
                group_id,
                tag,
                entry["round"],
                read_json(path),
            ])

            finished_count += 1

    if not finished_count:
        return None

    encoded = json.dumps(
        observations,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


def export_cycle(context):
    from scripts.common.remote_storage import enabled
    from scripts.common.remote_cwl import already_exported

    run_id = context["run_id"]

    root = resolve_data_path(
        context["capture_root"]
    )

    fingerprint_file = (
        root / ".last_cwl_export.json"
    )

    with single_runner():
        with lock_root(root, name=".capture.lock"):

            fingerprint = capture_fingerprint(root)

            published = published_batches(run_id)

            if published:

                for folder in published:
                    register_batch(run_id, folder)

            elif fingerprint is None:

                print(
                    "No hay guerras finalizadas para exportar."
                )

            else:

                if enabled():
                    unchanged = already_exported(
                        context,
                        fingerprint,
                    )

                else:
                    previous = (
                        read_json(fingerprint_file)
                        if fingerprint_file.exists()
                        else {}
                    )

                    unchanged = (
                        previous.get("sha256") == fingerprint
                        and (
                            EXPORT_ROOT
                            / previous["season"]
                            / previous["batch"]
                            / "manifest_ingesta.json"
                        ).is_file()
                    )

                if unchanged:

                    print(
                        "CWL sin cambios. No se genera lote."
                    )

                else:

                    folder = export(
                        root,
                        run_id=run_id,
                    )

                    register_batch(run_id, folder)

            if pending_batches(run_id):
                raise RuntimeError(
                    "Existen reservas sin publicar"
                )

            batches = get_batches(run_id)

            if batches and fingerprint is not None:

                batch = batches[-1]

                write_json_atomically(
                    fingerprint_file,
                    {
                        "sha256": fingerprint,
                        "season": batch["season"],
                        "batch": batch["batch"],
                    },
                )

    return batches


def process_cycle(run_id, retry_failed=False):
    run = get_run(run_id)

    if run["status"] == "SUCCESS":
        return

    if run["pipeline"] != "cwl":
        raise RuntimeError(
            "El ciclo pendiente pertenece a otro pipeline"
        )

    context = load_context(run_id)

    if (
        context["pipeline"] != run["pipeline"]
        or context["seasons"] != run["seasons"]
        or context["capture_root"] != run["capture_root"]
    ):
        raise RuntimeError("Contexto incoherente")

    resume_run(run_id)

    stage = "EXTRACTION"

    try:
        if get_run(run_id)["stage"] == "STARTED":

            extract_cycle(context)

            advance_run(
                run_id,
                "EXTRACTED",
            )

        stage = "EXPORT"

        if get_run(run_id)["stage"] == "EXTRACTED":

            export_cycle(context)

            advance_run(
                run_id,
                "EXPORTED",
            )

    except Exception as error:
        fail_run(run_id, stage, str(error))
        raise

    recover_cycle(
        run_id,
        retry_failed=retry_failed,
    )

    try:
        if get_run(run_id)["stage"] == "DBT_BUILT":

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

    parser.add_argument("--month")
    parser.add_argument("--root", type=Path)
    parser.add_argument("--previous", type=Path)

    parser.add_argument(
        "--mode",
        choices=["track", "discover", "extract"],
        default="track",
    )

    parser.add_argument(
        "--max-requests",
        type=int,
        default=3000,
    )

    parser.add_argument(
        "--max-per-division",
        type=int,
        default=24,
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
        if (
            args.max_requests < 1
            or args.max_per_division < 1
        ):
            raise ValueError("Límites no válidos")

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
                    )

                return

            month = args.month or current_month()

            validate_season(month)

            root = args.root or CWL_ROOT / month

            print("Temporada:", month)
            print("Capturas:", root)
            print("Modo:", args.mode)
            print("Presupuesto API:", args.max_requests)

            if not args.execute:
                print("Modo inspección.")
                return

            run_id = start_cycle(
                month,
                root,
                args.previous,
                args.mode,
                args.max_requests,
                args.max_per_division,
            )

            process_cycle(
                run_id,
                retry_failed=args.retry_failed,
            )

    except Exception as error:
        parser.exit(
            1,
            f"Ciclo detenido: {error}\n",
        )


if __name__ == "__main__":
    main()
