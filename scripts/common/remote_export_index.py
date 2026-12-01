"""Consulta y mantenimiento del índice remoto de exportaciones."""

import json
import os

from datetime import datetime, timezone

from scripts.common.config import CATALOG
from scripts.common.databricks import execute_sql
from scripts.common.files import read_ndjson
from scripts.common.export_identity import encode_key, identify
from scripts.orchestration.pipeline_state import literal


TABLE = f"{CATALOG}.control.exported_records"

CHUNK_SIZE = 200

RECORD_TYPES = {
    "guerras_normales.ndjson": "normal_war",
    "normal_war_coverage.ndjson": "normal_war_coverage",
    "normal_war_details.ndjson": "normal_war_detail",
}


def enabled():
    return os.getenv(
        "COC_REMOTE_EXPORT_INDEX", "false"
    ).lower() in {"1", "true", "yes"}


def chunks(values):
    values = list(values)

    for offset in range(0, len(values), CHUNK_SIZE):
        yield values[offset:offset + CHUNK_SIZE]


def fetch_records(season, record_type, keys):

    records = {}

    for group in chunks(sorted(set(keys))):

        values = ", ".join(
            literal(key)
            for key in group
        )

        rows = execute_sql(f"""
            select
                record_key,
                content_hash,
                unix_micros(fetched_at_utc),
                batch
            from {TABLE}
            where season = {literal(season)}
                and record_type = {literal(record_type)}
                and record_key in ({values})
        """)

        for key, fingerprint, micros, batch in rows:

            if key in records:
                raise RuntimeError(
                    f"Clave duplicada en el índice: {key}"
                )

            timestamp = (
                datetime.fromtimestamp(
                    int(micros) / 1_000_000,
                    tz=timezone.utc,
                )
                if micros is not None
                else None
            )

            records[key] = {
                "content_hash": fingerprint,
                "fetched_at_utc": timestamp,
                "batch": batch,
            }

    return records


def previous_warlog(season, wars, coverage):

    war_records = fetch_records(
        season,
        "normal_war",
        [
            encode_key(*key)
            for key in wars
        ],
    )

    previous_wars = {}

    for key, record in war_records.items():

        timestamp = record["fetched_at_utc"]

        rank = (
            timestamp.timestamp()
            if timestamp is not None
            else float("-inf"),
            int(record["batch"].split("_")[-1]),
        )

        previous_wars[tuple(json.loads(key))] = (
            rank,
            record["content_hash"],
        )

    coverage_keys = []

    for row in coverage:
        record = identify(
            "normal_war_coverage",
            row,
            "lote_000",
        )

        coverage_keys.append(record["record_key"])

    coverage_records = fetch_records(
        season,
        "normal_war_coverage",
        coverage_keys,
    )

    previous_coverage = set()

    for key in coverage_records:
        tag, timestamp = json.loads(key)

        previous_coverage.add((
            season,
            tag,
            datetime.fromisoformat(timestamp),
        ))

    return previous_wars, previous_coverage


def previous_details(season, selected):

    records = fetch_records(
        season,
        "normal_war_detail",
        [
            encode_key(record["war_id"])
            for _, record in selected
        ],
    )

    return {
        json.loads(key)[0]: (
            record["fetched_at_utc"],
            record["content_hash"],
        )
        for key, record in records.items()
    }


def rank(record):
    timestamp = record["fetched_at_utc"] or ""

    if record["record_type"] == "normal_war_detail":
        return timestamp, record["content_hash"]

    return (
        timestamp,
        int(record["batch"].split("_")[-1]),
    )


def merge_records(records):

    latest = {}

    for record in records:
        key = (
            record["season"],
            record["record_type"],
            record["record_key"],
        )

        previous = latest.get(key)

        if previous is None or rank(record) >= rank(previous):
            latest[key] = record

    schema = (
        "array<struct<"
        "season:string,"
        "record_type:string,"
        "record_key:string,"
        "content_hash:string,"
        "fetched_at_utc:string,"
        "batch:string>>"
    )

    for group in chunks(latest.values()):

        payload = json.dumps(
            group,
            ensure_ascii=False,
            separators=(",", ":"),
        )

        execute_sql(f"""
            merge into {TABLE} as target

            using (
                select
                    item.season,
                    item.record_type,
                    item.record_key,
                    item.content_hash,
                    cast(
                        item.fetched_at_utc as timestamp
                    ) as fetched_at_utc,
                    item.batch
                from (
                    select explode(
                        from_json(
                            {literal(payload)},
                            '{schema}'
                        )
                    ) as item
                )
            ) as source

            on target.season = source.season
                and target.record_type = source.record_type
                and target.record_key = source.record_key

            when matched and (
                (
                    source.fetched_at_utc >
                    target.fetched_at_utc
                )
                or (
                    target.fetched_at_utc is null
                    and source.fetched_at_utc is not null
                )
                or (
                    source.fetched_at_utc
                        <=> target.fetched_at_utc
                    and (
                        (
                            source.record_type = 'normal_war_detail'
                            and source.content_hash >
                                target.content_hash
                        )
                        or (
                            source.record_type <> 'normal_war_detail'
                            and cast(
                                substring(source.batch, 6)
                                as bigint
                            ) > cast(
                                substring(target.batch, 6)
                                as bigint
                            )
                        )
                    )
                )
            )

            then update set
                target.content_hash = source.content_hash,
                target.fetched_at_utc = source.fetched_at_utc,
                target.batch = source.batch,
                target.updated_at = current_timestamp()

            when not matched then insert (
                season,
                record_type,
                record_key,
                content_hash,
                fetched_at_utc,
                batch,
                updated_at
            )

            values (
                source.season,
                source.record_type,
                source.record_key,
                source.content_hash,
                source.fetched_at_utc,
                source.batch,
                current_timestamp()
            )
        """)


def index_batch(folder, manifest):

    records = []

    for filename in manifest["files"]:

        record_type = RECORD_TYPES.get(filename)

        if record_type is None:
            continue

        for row in read_ndjson(folder / filename):

            records.append(identify(
                record_type,
                row,
                manifest["batch"],
            ))

    if records:
        merge_records(records)

    print(
        f"Índice remoto actualizado: "
        f"{len(records)} registros",
        flush=True,
    )
