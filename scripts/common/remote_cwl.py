"""Persistencia acumulativa de temporadas CWL."""

import json

from datetime import datetime, timezone
from uuid import UUID

from databricks.sdk.errors import NotFound

from scripts.common.calendar import previous_month
from scripts.common.config import RUNS_ROOT
from scripts.common.files import write_json_atomically

from scripts.common.remote_storage import (
    CAPTURES_ROOT,
    CONTEXTS_ROOT,
    download_bytes,
    upload_bytes,
)

from scripts.common.remote_snapshots import restore_tree

from scripts.extraction.cwl_collect import previous_tags

from scripts.orchestration.run_context import (
    resolve_data_path,
    relative_data_path,
)

from scripts.orchestration.pipeline_state import (
    get_batch,
    get_batches,
    validate_season,
)


def read_remote_json(path):
    try:
        return json.loads(download_bytes(path))
    except NotFound:
        return None


def write_remote_json(path, value):
    upload_bytes(
        path,
        json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8"),
        overwrite=True,
    )


def state_path(season):
    validate_season(season)

    return (
        f"{CONTEXTS_ROOT}/"
        f"cwl-state-{season}.json"
    )


def seeds_path(season):
    validate_season(season)

    return (
        f"{CONTEXTS_ROOT}/"
        f"cwl-seeds-{season}.json"
    )


def get_state(season):
    state = read_remote_json(
        state_path(season)
    )

    if state is not None:

        if state["season"] != season:
            raise RuntimeError(
                "Estado CWL incoherente"
            )

        UUID(state["run_id"])

    return state


def publish_seeds(season, root):

    tags = sorted(set(previous_tags(root)))

    if not tags:
        print("No hay semillas CWL disponibles.")
        return

    write_remote_json(
        seeds_path(season),
        {
            "season": season,
            "clan_tags": tags,
        },
    )

    print(
        f"Semillas CWL persistidas: "
        f"{season} | {len(tags)} clanes"
    )


def restore_baseline(context):

    season = context["seasons"][0]

    root = resolve_data_path(
        context["capture_root"]
    )

    state = get_state(season)

    if state is not None:

        source = (
            f"{CAPTURES_ROOT}/"
            f"{state['run_id']}.zip"
        )

        if not restore_tree(source, root):
            raise RuntimeError(
                "No existe la captura CWL confirmada"
            )

    else:
        root.mkdir(
            parents=True,
            exist_ok=True,
        )

    options = context["cwl_options"]

    if options["mode"] != "discover":
        options["previous"] = None

        print(
            "Semillas históricas omitidas:",
            options["mode"],
        )

        return

    previous = previous_month(
        datetime.strptime(
            season, "%Y-%m"
        ).replace(tzinfo=timezone.utc)
    )

    seeds = read_remote_json(
        seeds_path(previous)
    )

    options["previous"] = None

    if seeds is not None:

        if seeds["season"] != previous:
            raise RuntimeError(
                "Temporada de semillas incorrecta"
            )

        directory = (
            RUNS_ROOT
            / context["run_id"]
            / "previous_cwl"
        )

        directory.mkdir(
            parents=True,
            exist_ok=True,
        )

        write_json_atomically(
            directory / "manifest.json",
            {
                "groups": {
                    "historical_seeds": {
                        "clan_tags": seeds["clan_tags"]
                    }
                }
            },
        )

        options["previous"] = relative_data_path(
            directory
        )

        print(
            "Semillas históricas recuperadas:",
            len(seeds["clan_tags"]),
        )


def historical_batch_loaded(season, batch):

    from scripts.common.config import CATALOG
    from scripts.common.databricks import execute_sql
    from scripts.common.remote_storage import RAW_ROOT
    from scripts.orchestration.pipeline_state import (
        literal,
        validate_batch,
    )

    validate_season(season)
    validate_batch(batch)

    manifest = read_remote_json(
        f"{RAW_ROOT}/{season}/{batch}/manifest_ingesta.json"
    )

    if manifest is None:
        return False

    if (
        manifest["season"] != season
        or manifest["batch"] != batch
        or manifest["kind"] != "cwl"
    ):
        return False

    files = manifest["files"]

    if set(files) != {"groups.ndjson", "wars.ndjson"}:
        return False

    rows = execute_sql(f"""
        select
            file_name,
            sha256,
            rows_expected,
            rows_loaded,
            status
        from {CATALOG}.bronze.coc_load_files
        where season = {literal(season)}
            and batch = {literal(batch)}
            and kind = 'cwl'
    """)

    if len(rows) != len(files):
        return False

    verified = set()

    for name, sha, expected, loaded, status in rows:

        if name not in files or name in verified:
            return False

        metadata = files[name]

        if (
            status != "LOADED"
            or sha != metadata["sha256"]
            or expected is None
            or loaded is None
            or int(expected) != metadata["rows"]
            or int(loaded) != metadata["rows"]
        ):
            return False

        verified.add(name)

    return verified == set(files)


def already_exported(context, fingerprint):

    if fingerprint is None:
        return False

    season = context["seasons"][0]
    state = get_state(season)

    if not state:
        return False

    if state.get("exported_sha256") != fingerprint:
        return False

    batch = state.get("batch")

    if not batch:
        return False

    record = get_batch(season, batch)

    if record is not None:

        return (
            record["stage"] == "DBT_BUILT"
            and record["kind"] == "cwl"
        )

    return historical_batch_loaded(season, batch)



def confirm_season(context):

    from scripts.orchestration.cwl_monthly import (
        capture_fingerprint,
    )

    season = context["seasons"][0]
    run_id = context["run_id"]

    root = resolve_data_path(
        context["capture_root"]
    )

    fingerprint = capture_fingerprint(root)

    batches = get_batches(run_id)

    if len(batches) > 1:
        raise RuntimeError(
            "Más de un lote CWL en el ciclo"
        )

    batch = None

    if batches:

        record = batches[0]

        if record["stage"] != "DBT_BUILT":
            raise RuntimeError(
                "Lote CWL no confirmado"
            )

        batch = record["batch"]

    elif fingerprint is not None:

        previous = get_state(season)

        if (
            previous is None
            or not already_exported(
                context,
                fingerprint,
            )
        ):
            raise RuntimeError(
                "Captura CWL sin exportación confirmada"
            )

        batch = previous["batch"]

    publish_seeds(season, root)

    write_remote_json(
        state_path(season),
        {
            "season": season,
            "run_id": run_id,
            "exported_sha256": fingerprint,
            "batch": batch,
        },
    )

    print(
        f"Estado CWL confirmado: "
        f"{season} | {run_id}"
    )
