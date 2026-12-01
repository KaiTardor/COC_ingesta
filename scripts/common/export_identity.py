"""Identificación canónica de registros exportados."""

import hashlib
import json

from datetime import datetime, timezone

from scripts.export.exportar_warlog_incremental import (
    content_hash as warlog_hash,
)

from scripts.export.exportar_guerras_detalladas import (
    content_hash as currentwar_hash,
)


def canonical_hash(value):
    encoded = json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


def encode_key(*values):
    return json.dumps(
        values,
        ensure_ascii=False,
        separators=(",", ":"),
    )


def normalize_timestamp(value):
    if not value:
        return None

    timestamp = datetime.fromisoformat(value)

    if timestamp.tzinfo is None:
        raise ValueError(
            "Fecha sin zona horaria"
        )

    return timestamp.astimezone(
        timezone.utc
    ).isoformat(timespec="microseconds")


def identify(record_type, row, batch):

    fetched = normalize_timestamp(
        row.get("fetched_at_utc")
    )

    if record_type == "normal_war":

        key = encode_key(
            row["war_id"],
            row["clan_tag"],
        )

        fingerprint = warlog_hash(row)

    elif record_type == "normal_war_coverage":

        if fetched is None:
            raise ValueError("Cobertura sin fecha")

        key = encode_key(
            row["clan_tag"],
            fetched,
        )

        fingerprint = canonical_hash(
            row["payload"]
        )

    elif record_type == "normal_war_detail":

        key = encode_key(
            row["war_id"]
        )

        fingerprint = currentwar_hash(row)

    elif record_type == "cwl_group":

        key = encode_key(
            row["group_id"]
        )

        fingerprint = canonical_hash({
            "division_id": row["division_id"],
            "division_name": row["division_name"],
            "payload": row["payload"],
        })

    elif record_type == "cwl_war":

        key = encode_key(
            row["war_tag"]
        )

        fingerprint = canonical_hash({
            "group_id": row["group_id"],
            "division_id": row["division_id"],
            "division_name": row["division_name"],
            "round_number": row["round_number"],
            "payload": row["payload"],
        })

    else:
        raise ValueError(
            f"Tipo de registro desconocido: {record_type}"
        )

    return {
        "season": row["season"],
        "record_type": record_type,
        "record_key": key,
        "content_hash": fingerprint,
        "fetched_at_utc": fetched,
        "batch": batch,
    }
