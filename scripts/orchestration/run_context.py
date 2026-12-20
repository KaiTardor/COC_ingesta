"""Contexto local y persistente de los ciclos de ingesta."""

import re

from pathlib import Path
from uuid import UUID

from scripts.common.api import RequestUsage
from scripts.common.calendar import utc_now

from scripts.common.config import (
    DATA_ROOT,
    RUNS_ROOT,
    EXPORT_ROOT,
)

from scripts.common.files import (
    read_json,
    write_json_atomically,
)

from scripts.orchestration.pipeline_state import (
    PIPELINES,
    validate_season,
    validate_batch,
)


from scripts.common.remote_storage import (
    enabled,
    save_context as persist_context,
    restore_context,
)


def save_context(context):
    persist_context(
        context,
        context_path(context["run_id"]),
    )


def context_path(run_id):
    run_id = str(UUID(str(run_id)))

    return RUNS_ROOT / run_id / "context.json"


def relative_data_path(path):
    path = Path(path).resolve()

    return path.relative_to(
        DATA_ROOT.resolve()
    ).as_posix()


def resolve_data_path(path):
    result = (DATA_ROOT / path).resolve()

    result.relative_to(DATA_ROOT.resolve())

    return result


def existing_batches(seasons):
    batches = []

    for season in sorted(set(seasons)):
        validate_season(season)

        directory = EXPORT_ROOT / season

        if not directory.is_dir():
            continue

        for folder in sorted(directory.iterdir()):
            if (
                folder.is_dir()
                and re.fullmatch(r"lote_\d+", folder.name)
            ):
                batches.append(
                    f"{season}/{folder.name}"
                )

    return batches


def create_context(
    run_id,
    pipeline,
    seasons,
    capture_root,
    clans=None,
    *,
    historical=False,
    api_budget=None,
    max_429_retries=2,
    recovery_requests=None,
):
    if pipeline not in PIPELINES:
        raise ValueError("Pipeline no válido")

    seasons = sorted(set(seasons))

    if not seasons:
        raise ValueError("No hay temporadas")

    for season in seasons:
        validate_season(season)

    path = context_path(run_id)

    if path.exists():
        raise FileExistsError(
            f"El contexto ya existe: {run_id}"
        )

    context = {
        "version": 1,
        "run_id": str(run_id),
        "pipeline": pipeline,
        "seasons": seasons,
        "capture_root": relative_data_path(capture_root),
        "clans": list(dict.fromkeys(clans or [])),
        "initial_batches": existing_batches(seasons),
        "reserved_batches": [],
        "created_at": utc_now().isoformat(),
    }

    if historical:
        context["historical"] = True
    if recovery_requests is not None:
        context["recovery_requests"] = recovery_requests
        context["recovery_attempted"] = []

    if historical and (api_budget is not None or max_429_retries != 2):
        usage = RequestUsage(
            limit=api_budget,
            max_429_retries=max_429_retries,
        )
        context["api_budget"] = api_budget
        context["max_429_retries"] = max_429_retries
        context["api_usage"] = usage.as_dict()

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    save_context(context)

    return context


def load_context(run_id):
    path = context_path(run_id)

    if enabled():
        context = restore_context(run_id, path)
    else:
        context = read_json(path)

    if context["run_id"] != str(run_id):
        raise RuntimeError("Contexto incoherente")

    if context["version"] != 1:
        raise RuntimeError("Versión de contexto no admitida")

    return context


def reserve_batch(run_id, season, batch):
    validate_season(season)
    validate_batch(batch)

    context = load_context(run_id)

    if season not in context["seasons"]:
        raise ValueError("Temporada ajena al ciclo")

    key = f"{season}/{batch}"

    if key in context["initial_batches"]:
        raise ValueError("El lote ya existía antes del ciclo")

    if key in context["reserved_batches"]:
        return context

    if (EXPORT_ROOT / season / batch).exists():
        raise FileExistsError(
            f"El lote ya existe: {key}"
        )

    context["reserved_batches"].append(key)

    save_context(context)

    return context


def published_batches(run_id):
    context = load_context(run_id)

    result = []

    for key in context["reserved_batches"]:
        folder = EXPORT_ROOT / key

        if (folder / "manifest_ingesta.json").is_file():
            result.append(folder)

    return result


def pending_batches(run_id):
    context = load_context(run_id)

    result = []

    for key in context["reserved_batches"]:
        folder = EXPORT_ROOT / key

        if not (folder / "manifest_ingesta.json").is_file():
            result.append(folder)

    return result
