"""Inspección y carga de guerras normales de meses cerrados."""

from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.common.api import RequestUsage, get_token, request_budget
from scripts.common.calendar import current_month
from scripts.common.config import EXPORT_ROOT
from scripts.common.files import read_json
from scripts.common.remote_export_index import enabled, previous_warlog
from scripts.export.exportar_warlog_incremental import (
    read_captures,
    read_exported_batches,
    select_pending_wars,
)
from scripts.extraction.buscar_guerras_normales import collect_automatic
from scripts.orchestration import normal_wars_daily
from scripts.orchestration.pipeline_state import pending_runs, validate_season
from scripts.orchestration.run_context import load_context
from scripts.tracking.gestionar_tracking import cwl_tracked_clans


def historical_months(first, last=None):
    last = last or first
    for month in (first, last):
        validate_season(month)
    if first > last or last >= current_month():
        raise ValueError("Indica un rango ordenado de meses cerrados")

    first_year, first_month = map(int, first.split("-"))
    last_year, last_month = map(int, last.split("-"))
    months = []
    for index in range(first_year * 12 + first_month - 1, last_year * 12 + last_month):
        year, month = divmod(index, 12)
        months.append(f"{year:04d}-{month + 1:02d}")
    return months


def captured_tags(root, month):
    manifest = read_json(root / month / "manifest.json")
    return [
        tag for tag in sorted(manifest["clan_tags"])
        if (root / month / "clanes" / f"{tag[1:]}.json").is_file()
        and (root / month / "intentos" / f"{tag[1:]}.json").is_file()
    ]


def inspect_history(months, tags, *, max_requests=None, max_429_retries=2):
    usage = RequestUsage(
        limit=max_requests,
        max_429_retries=max_429_retries,
    )
    with TemporaryDirectory(prefix="coc-warlog-historico-") as directory:
        root = Path(directory)
        with request_budget(usage):
            collect_automatic(root, months, tags, get_token(interactive=False))
        return [
            inspect_month(root, month, tags=captured_tags(root, month))
            for month in months
        ]


def inspect_month(root, month, tags=None):
    wars, coverage = read_captures(root / month, month, tags)
    if enabled():
        previous_wars, _ = previous_warlog(month, wars, [])
    else:
        previous_wars, _ = read_exported_batches(EXPORT_ROOT, month)

    _, stats = select_pending_wars(wars, previous_wars)
    observations = [row["payload"] for row in coverage]
    return {
        "month": month,
        "available": len(wars),
        "reaches_start": sum(
            row["status"] == "ok" and row["history_reaches_month_start"]
            for row in observations
        ),
        "without_start": sum(
            row["status"] == "ok" and not row["history_reaches_month_start"]
            for row in observations
        ),
        "failed": sum(row["status"] != "ok" for row in observations),
        **stats,
    }


def prepare_historical(args, result):
    months = historical_months(args.historical_month, args.historical_end_month)

    if not args.dry_run:
        runs = pending_runs()
        if runs:
            if len(runs) == 1 and runs[0]["pipeline"] == "warlog":
                run_id = runs[0]["run_id"]
                context = load_context(run_id)
                if context.get("historical") and context["seasons"] == months:
                    return result(run_id, "prepare")
            raise RuntimeError("Hay un ciclo pendiente; complétalo antes de iniciar este histórico")

    tags = cwl_tracked_clans(limit=args.max_clans)
    if tags and not args.dry_run:
        run_id = normal_wars_daily.start_cycle(
            months,
            tags,
            historical=True,
            api_budget=args.max_requests,
            max_429_retries=args.max_429_retries,
        )
        return result(run_id, "prepare")

    return {
        "action": "prepare",
        "flow": "warlog",
        "run_id": None,
        "has_work": False,
        "status": "DRY_RUN" if tags else "NO_WORK",
        "seasons": months,
        "clans_queried": len(tags),
        "history": inspect_history(
            months,
            tags,
            max_requests=args.max_requests,
            max_429_retries=args.max_429_retries,
        ) if tags else [],
    }


RECOVERY_CLAIM_HOURS = 1


def start_recovery_request(max_requests=3000, max_429_retries=2):
    """Reclama y arranca un único run histórico acotado.

    Se ejecuta después de la ingesta ordinaria (trabajo aparte del
    workflow programado de warlog), nunca en lugar de ella.
    """

    from datetime import timedelta
    from uuid import uuid4

    from scripts.common.calendar import utc_now
    from scripts.tracking.recovery_requests import (
        claim_requests,
        finalize_run_request,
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
            deadline_hours=1,
        )

    except Exception:
        finalize_run_request(run_id, "temporary_failure")
        raise


def prepare_recovery(args, result):
    """Prepara el trabajo de recuperación de un ciclo programado.

    La ingesta ordinaria conserva la prioridad: si hay un ciclo
    pendiente se retoma ese ciclo y la recuperación espera en cola.
    """

    runs = pending_runs()

    if len(runs) > 1:
        raise RuntimeError(
            "Existe más de un ciclo pendiente"
        )

    if runs:
        return result(runs[0]["run_id"], "prepare")

    from scripts.tracking.recovery_requests import (
        reconcile_requests,
        recovery_due,
    )

    try:
        reconciled = reconcile_requests()

        if reconciled:
            print("Solicitudes reconciliadas:", reconciled)

    except Exception as error:
        print("Aviso: reconciliación no disponible:", error)

    if not recovery_due(
        interval_hours=getattr(args, "recovery_interval_hours", 0),
    ):
        return {
            "action": "prepare",
            "flow": "warlog",
            "run_id": None,
            "has_work": False,
            "status": "NO_WORK",
        }

    run_id = start_recovery_request(
        max_requests=args.max_requests,
        max_429_retries=args.max_429_retries,
    )

    if run_id is None:
        return {
            "action": "prepare",
            "flow": "warlog",
            "run_id": None,
            "has_work": False,
            "status": "NO_WORK",
        }

    return result(run_id, "prepare")
