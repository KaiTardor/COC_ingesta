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
