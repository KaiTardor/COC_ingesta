"""Punto de entrada común para la orquestación del pipeline."""

import argparse
import traceback

from datetime import datetime, timezone
from pathlib import Path

from scripts.common.calendar import (
    current_month,
    previous_month,
    months_to_process,
)

from scripts.common.config import (
    CWL_ROOT,
    LOCK_ROOT,
    MONTH_GRACE_DAYS,
)

from scripts.common.files import lock_root, read_json

from scripts.tracking.gestionar_tracking import pending_clans

from scripts.orchestration import (
    normal_wars_daily,
    currentwar_cycle,
    cwl_monthly,
)

from scripts.orchestration.pipeline_state import (
    pending_runs,
    validate_season,
)


FLOWS = {
    "warlog": normal_wars_daily,
    "currentwar": currentwar_cycle,
    "cwl": cwl_monthly,
}


def previous_cwl_root(month):
    date = datetime.strptime(
        month,
        "%Y-%m",
    ).replace(tzinfo=timezone.utc)

    previous = previous_month(date)

    canonical = CWL_ROOT / previous

    if (canonical / "manifest.json").is_file():
        return canonical

    candidates = []

    for path in CWL_ROOT.glob("*/manifest.json"):
        manifest = read_json(path)

        if manifest.get("season") == previous:
            candidates.append(path.parent)

    if len(candidates) > 1:
        raise RuntimeError(
            "Existen varias capturas anteriores. "
            "Indica --previous explícitamente."
        )

    return candidates[0] if candidates else None


def process_pending(run, retry_failed=False):
    pipeline = run["pipeline"]

    print("Recuperando ciclo:", run["run_id"])
    print("Pipeline:", pipeline)
    print("Etapa:", run["stage"])

    FLOWS[pipeline].process_cycle(
        run["run_id"],
        retry_failed=retry_failed,
    )


RECOVERY_CLAIM_HOURS = 72


def start_recovery_flow(max_requests=3000, max_429_retries=2):
    """Arranca, si toca, un run histórico acotado para una solicitud.

    Se ejecuta dentro del workflow programado de warlog (sin workflow
    por petición), como máximo una vez por intervalo de recuperación,
    de modo que la ingesta ordinaria conserva la prioridad.
    """

    from datetime import timedelta
    from uuid import uuid4

    from scripts.common.calendar import utc_now
    from scripts.orchestration.warlog_historical import historical_months
    from scripts.tracking.recovery_requests import (
        claim_requests,
        finalize_run_request,
        release_claimed_request_sql,
        release_expired_requests,
    )

    release_expired_requests()

    run_id = str(uuid4())
    claim_expires_at = (
        utc_now() + timedelta(hours=RECOVERY_CLAIM_HOURS)
    ).isoformat()

    claimed = claim_requests(
        limit=1,
        run_id=run_id,
        claim_expires_at=claim_expires_at,
    )

    if not claimed:
        return None

    row = claimed[0]
    request_id = row["request_id"]

    try:
        months = historical_months(
            row["months_from"],
            row["months_to"] or row["months_from"],
        )

        if row.get("last_recovered_month"):
            months = [
                month for month in months
                if month > row["last_recovered_month"]
            ]

        if not months:
            finalize_run_request(
                run_id,
                "recovered",
                row.get("last_recovered_month"),
            )
            return None

        print("Recuperación histórica:", row["clan_tag"])
        print("Meses:", ", ".join(months))

        return normal_wars_daily.start_cycle(
            months,
            [row["clan_tag"]],
            historical=True,
            api_budget=min(max_requests, int(row["max_requests"])),
            max_429_retries=min(
                max_429_retries,
                int(row["max_429_retries"]),
            ),
            run_id=run_id,
        )

    except Exception:
        from scripts.common.databricks import execute_sql

        execute_sql(release_claimed_request_sql(request_id))
        raise


def start_tracking_flow(flow, limit, execute, max_requests=3000, max_429_retries=2):
    months = months_to_process(
        grace_days=MONTH_GRACE_DAYS
    )

    clans = pending_clans(
        flow,
        limit=limit,
    )

    print("Pipeline:", flow)
    print("Temporadas:", ", ".join(months))
    print("Clanes pendientes:", len(clans))

    if not execute:
        return None

    if flow == "warlog":
        from scripts.tracking.recovery_requests import recovery_due

        if recovery_due():
            run_id = start_recovery_flow(
                max_requests=max_requests,
                max_429_retries=max_429_retries,
            )

            if run_id is not None:
                return run_id

    if not clans:
        return None

    return FLOWS[flow].start_cycle(
        months,
        clans,
    )


def start_cwl_flow(args):
    month = args.month or current_month()

    validate_season(month)

    root = args.root or CWL_ROOT / month

    previous = (
        args.previous
        or previous_cwl_root(month)
    )

    print("Pipeline: cwl")
    print("Temporada:", month)
    print("Capturas:", root)
    print("Temporada anterior:", previous)
    print("Modo:", args.mode)

    if not args.execute:
        return None

    return cwl_monthly.start_cycle(
        month,
        root,
        previous,
        args.mode,
        args.max_requests,
        args.max_per_division,
    )


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--flow",
        choices=FLOWS,
        required=True,
    )

    parser.add_argument(
        "--max-clans",
        type=int,
        default=5,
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
            args.max_clans < 0
            or args.max_requests < 1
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

                if args.execute:
                    process_pending(
                        run,
                        retry_failed=args.retry_failed,
                    )

                else:
                    print("Ciclo pendiente:", run["run_id"])
                    print("Pipeline:", run["pipeline"])
                    print("Etapa:", run["stage"])
                    print("Modo inspección.")

                return

            if args.flow == "cwl":
                run_id = start_cwl_flow(args)

            else:
                run_id = start_tracking_flow(
                    args.flow,
                    args.max_clans,
                    args.execute,
                )

            if not args.execute:
                print("Modo inspección.")
                return

            if run_id is None:
                print("No hay trabajo pendiente.")
                return

            FLOWS[args.flow].process_cycle(
                run_id,
                retry_failed=args.retry_failed,
            )

    except Exception as error:
        traceback.print_exc()
        parser.exit(
            1,
            f"Pipeline detenido: {error}\n",
        )


if __name__ == "__main__":
    main()
