"""Orquestación recuperable del ciclo diario de guerras normales."""

import argparse
import subprocess
import sys

from uuid import uuid4


from scripts.common.calendar import months_to_process

from scripts.common.config import (
    MONTH_GRACE_DAYS,
    RUNS_ROOT,
    EXPORT_ROOT,
    LOCK_ROOT,
)

from scripts.common.api import RequestUsage, get_token, request_budget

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
    save_context,
)

from scripts.orchestration.recuperar_pipeline import (
    recover_cycle,
)


def start_cycle(months, clans, *, historical=False, api_budget=None, max_429_retries=2,
                run_id=None, deadline_hours=72, recovery_requests=None):
    run_id = run_id or str(uuid4())

    capture_root = (
        RUNS_ROOT / run_id / "captures"
    )

    create_context(
        run_id,
        "warlog",
        months,
        capture_root,
        clans=clans,
        historical=historical,
        api_budget=api_budget,
        max_429_retries=max_429_retries,
        **({"recovery_requests": recovery_requests} if recovery_requests is not None else {}),
    )

    deadline_at = None

    if historical:
        from datetime import timedelta

        from scripts.common.calendar import utc_now

        deadline_at = (
            utc_now() + timedelta(hours=deadline_hours)
        ).isoformat()

    create_run(
        pipeline="warlog",
        capture_root=relative_data_path(capture_root),
        seasons=months,
        run_id=run_id,
        deadline_at=deadline_at,
    )

    print(f"Ciclo creado: {run_id}")

    return run_id


def clan_captured(root, months, tag, *, require_success=False):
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

            if (
                require_success
                and coverage["status"] not in {
                    "ok", "http_403", "http_404"
                }
            ):
                return False

        timestamp = attempt["fetched_at_utc"]

        if snapshot["fetched_at_utc"] != timestamp:
            return False

        timestamps.add(timestamp)

    return len(timestamps) == 1


def extract_cycle(context):
    root = resolve_data_path(
        context["capture_root"]
    )
    if "recovery_requests" in context:
        return extract_recovery_batch(context, root)

    months = context["seasons"]
    clans = context["clans"]
    historical = bool(context.get("historical"))

    remaining = [
        tag for tag in clans
        if not clan_captured(root, months, tag, require_success=historical)
    ]

    print("Clanes previstos:", len(clans))
    print("Clanes pendientes:", len(remaining))

    if not remaining:
        return len(clans)

    token = get_token(interactive=False)

    usage = None
    if historical:
        usage = RequestUsage.from_dict(
            context.get("api_usage")
        ) or RequestUsage()

    for index, tag in enumerate(remaining, 1):
        print(
            f"\nExtracción {index}/{len(remaining)}: {tag}"
        )

        if usage is not None:
            with request_budget(usage):
                collect_automatic(
                    root,
                    months,
                    [tag],
                    token,
                )
        else:
            collect_automatic(root, months, [tag], token)

        if not clan_captured(root, months, tag, require_success=historical):
            if historical:
                break
            raise RuntimeError(
                f"Captura incompleta: {tag}"
            )

        if historical:
            context["api_usage"] = usage.as_dict()
            save_context(context)

        attempt = read_json(
            root
            / months[0]
            / "intentos"
            / f"{tag[1:]}.json"
        )

        if (
            not historical
            and attempt["coverage"]["status"] == "http_429"
        ):
            raise RuntimeError(
                "Límite de peticiones API alcanzado"
            )


    return len(clans)


def extract_recovery_batch(context, root):
    from datetime import datetime, timedelta
    from scripts.common.calendar import utc_now

    root.mkdir(parents=True, exist_ok=True)
    usage = RequestUsage.from_dict(context["api_usage"])
    deadline = datetime.fromisoformat(context["created_at"]) + timedelta(minutes=45)
    attempted = context["recovery_attempted"]
    token = None
    for request in context["recovery_requests"]:
        tag = request["clan_tag"]
        if tag in attempted:
            continue
        limit = min(usage.limit - usage.requests, int(request["max_requests"]))
        retries = min(usage.max_429_retries - usage.retries_429, int(request["max_429_retries"]))
        if usage.requests >= usage.limit or retries < 0 or utc_now() >= deadline:
            break
        if limit <= 0:
            continue

        if token is None:
            token = get_token(interactive=False)
        # Reserve before calling the API. A crashed runner cannot spend the
        # same reservation again, even if its capture files were lost.
        attempted.append(tag)
        usage.requests += limit
        previous_retries = usage.retries_429
        usage.retries_429 = usage.max_429_retries + 1
        context["api_usage"] = usage.as_dict()
        save_context(context)
        clan_usage = RequestUsage(limit=limit, max_429_retries=retries,
                                  deadline_at=deadline.timestamp())
        with request_budget(clan_usage):
            collect_automatic(root, request["months"], [tag], token)
        usage.requests -= limit - clan_usage.requests
        usage.retries_429 = previous_retries + clan_usage.retries_429
        context["api_usage"] = usage.as_dict()
        save_context(context)
    return len(attempted)


def export_cycle(context):
    run_id = context["run_id"]

    root = resolve_data_path(
        context["capture_root"]
    )

    with single_runner():

        # Recuperar lotes publicados antes de una interrupción.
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

            directory = root / month

            if not (directory / "manifest.json").is_file():
                if context["clans"] and "recovery_requests" not in context:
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
    if context.get("historical"):
        return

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
        stdout=sys.stderr,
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
        stdout=sys.stderr,
    )


def process_cycle(
    run_id,
    retry_failed=False,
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
            count = extract_cycle(context)

            advance_run(
                run_id,
                "EXTRACTED",
                clans_queried=count,
            )


        error_stage = "EXPORT"

        run = get_run(run_id)

        if run["stage"] == "EXTRACTED":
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

    # Este módulo ya registra sus propios errores.
    recover_cycle(
        run_id,
        retry_failed=retry_failed,
    )


    error_stage = "TRACKING"

    try:
        run = get_run(run_id)

        if run["stage"] == "DBT_BUILT":
            update_tracking(context)

            if not context.get("historical") and get_batches(run_id):
                sync_tracking()

            if "recovery_requests" in context:
                from scripts.orchestration.warlog_historical import finalize_recovery_batch

                finalize_recovery_batch(context)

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
            )

    except Exception as error:
        parser.exit(
            1,
            f"Ciclo detenido: {error}\n",
        )


if __name__ == "__main__":
    main()
