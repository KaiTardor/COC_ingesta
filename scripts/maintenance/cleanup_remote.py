"""Limpieza controlada de snapshots remotos."""

import argparse
import json
import re

from datetime import datetime, timezone, timedelta
from uuid import UUID

from databricks.sdk.errors import NotFound

from scripts.common.config import CATALOG
from scripts.common.databricks import (
    execute_sql,
    workspace_client,
    retry_http,
)

from scripts.common.remote_storage import (
    CAPTURES_ROOT,
    CONTEXTS_ROOT,
    list_directory,
)

from scripts.common.remote_cwl import (
    get_state,
)


SNAPSHOT_DAYS = 7
CONTEXT_DAYS = 30

UUID_PATTERN = (
    r"[0-9a-f]{8}-"
    r"[0-9a-f]{4}-"
    r"[0-9a-f]{4}-"
    r"[0-9a-f]{4}-"
    r"[0-9a-f]{12}"
)


def completed_runs():

    rows = execute_sql(f"""
        select
            r.run_id,
            r.pipeline,
            to_json(r.seasons),
            unix_micros(r.finished_at)
        from {CATALOG}.control.pipeline_runs r
        where r.stage = 'COMPLETED'
            and r.status = 'SUCCESS'
            and r.finished_at is not null
            and not exists (
                select 1
                from {CATALOG}.control.pipeline_batches b
                where b.run_id = r.run_id
                    and b.stage <> 'DBT_BUILT'
            )
    """)

    return {
        str(UUID(run_id)): {
            "pipeline": pipeline,
            "seasons": json.loads(seasons),
            "finished_at": datetime.fromtimestamp(
                int(micros) / 1_000_000,
                tz=timezone.utc,
            ),
        }
        for run_id, pipeline, seasons, micros in rows
    }


def protected_cwl_runs():

    protected = {}

    captures = {
        entry.name
        for entry in list_directory(CAPTURES_ROOT)
        if not entry.is_directory
    }

    for entry in list_directory(CONTEXTS_ROOT):

        if entry.is_directory:
            continue

        name = entry.name

        match = re.fullmatch(
            r"cwl-state-(\d{4}-\d{2})\.json",
            name,
        )

        if match:
            state = get_state(match.group(1))

            if state is None:
                raise RuntimeError(
                    f"No se pudo leer {name}"
                )

            run_id = str(UUID(state["run_id"]))

            if f"{run_id}.zip" not in captures:
                raise RuntimeError(
                    f"Snapshot CWL protegido inexistente: {run_id}"
                )

            protected[match.group(1)] = run_id

    return protected


def candidates(now=None):

    now = now or datetime.now(timezone.utc)

    runs = completed_runs()
    protected = protected_cwl_runs()

    result = []

    for root in (CAPTURES_ROOT, CONTEXTS_ROOT):

        for entry in list_directory(root):

            if entry.is_directory:
                continue

            name = entry.name

            snapshot = re.fullmatch(
                rf"({UUID_PATTERN})\.zip",
                name,
            )

            context = re.fullmatch(
                rf"({UUID_PATTERN})\.json",
                name,
            )

            batch = re.fullmatch(
                rf"({UUID_PATTERN})"
                r"\.\d{4}-\d{2}"
                r"\.lote_\d+\.zip",
                name,
            )

            if root == CAPTURES_ROOT and snapshot:

                run_id = snapshot.group(1)
                retention = SNAPSHOT_DAYS

                if run_id in protected.values():
                    continue

                # Si no existe una referencia CWL
                # confirmada, no borrar sus capturas.
                if (
                    run_id in runs
                    and runs[run_id]["pipeline"] == "cwl"
                    and (
                        not runs[run_id]["seasons"]
                        or not all(
                            season in protected
                            for season in runs[run_id]["seasons"]
                        )
                    )
                ):
                    continue

            elif root == CONTEXTS_ROOT and batch:

                run_id = batch.group(1)
                retention = SNAPSHOT_DAYS

            elif root == CONTEXTS_ROOT and context:

                run_id = context.group(1)
                retention = CONTEXT_DAYS

            else:
                continue

            if run_id not in runs:
                continue

            age = now - runs[run_id]["finished_at"]

            if age < timedelta(days=retention):
                continue

            result.append({
                "path": f"{root}/{name}",
                "run_id": run_id,
                "age_days": age.days,
                "size": entry.file_size or 0,
            })

    return result


def delete_file(path):

    try:
        retry_http(
            workspace_client().files.delete,
            path,
        )

    except NotFound:
        pass


def main():

    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    args = parser.parse_args()

    files = candidates()

    total = sum(
        item["size"] for item in files
    )

    print("Archivos candidatos:", len(files))
    print(
        f"Espacio recuperable: "
        f"{total / 1024**2:.2f} MB"
    )

    for item in files:

        print(
            f"{item['age_days']} días | "
            f"{item['path']}"
        )

        if args.execute:
            delete_file(item["path"])
            print("Eliminado.")

    if args.execute:
        print("Limpieza completada.")
    else:
        print("Modo inspección. No se eliminan archivos.")


if __name__ == "__main__":
    main()
