
#!/usr/bin/env python3
"""Activa o reactiva el seguimiento de clanes."""

import argparse
import os
import re
from datetime import timezone
from pathlib import Path

from scripts.common.config import (
    CATALOG,
    USER_TRACKING_DAYS,
)

from scripts.common.databricks import execute_sql

from scripts.common.api import normalize_tag


def build_merge(tags, manual=False, *, requested_at_by_tag=None):
    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        CATALOG,
    ):
        raise ValueError("Catálogo no válido")

    if isinstance(tags, str):
        tags = [tags]

    tags = sorted({
        normalize_tag(tag, strict=True)
        for tag in tags
    })

    if not tags:
        raise ValueError("No hay tags de clanes")

    requested_at = "current_timestamp()"
    columns = "clan_tag"
    matched_condition = ""
    last_seen_at = "s.requested_at"
    updated_at = "s.requested_at"

    if requested_at_by_tag is None:
        values = ", ".join(f"('{tag}')" for tag in tags)
    else:
        if manual or set(tags) != requested_at_by_tag.keys():
            raise ValueError("Se requiere una fecha por tag para las solicitudes")

        rows = []
        for tag in tags:
            timestamp = requested_at_by_tag[tag]
            if timestamp.utcoffset() is None:
                raise ValueError("Fecha de activación sin zona horaria")
            utc_timestamp = timestamp.astimezone(timezone.utc).isoformat()
            rows.append(f"('{tag}', cast('{utc_timestamp}' as timestamp))")

        values = ", ".join(rows)
        columns = "clan_tag, activation_started_at"
        requested_at = "activation_started_at"
        matched_condition = """
            and not coalesce(t.manual_tracking, false)
            and (
                t.tracking_until is null
                or t.tracking_until < s.tracking_until
            )"""
        last_seen_at = "greatest(t.last_seen_at, s.requested_at)"
        updated_at = "greatest(t.updated_at, s.requested_at)"

    source = "MANUAL" if manual else "USER"
    manual_sql = "true" if manual else "false"

    return f"""
        merge into
            {CATALOG}.control.clan_tracking t

        using (
            select
                clan_tag,
                '{source}' as discovery_source,
                {manual_sql} as manual_tracking,
                {requested_at} as requested_at,
                {requested_at}
                    + interval {USER_TRACKING_DAYS} days
                    as tracking_until
            from values {values} as seeds({columns})
        ) s

        on t.clan_tag = s.clan_tag

        when matched{matched_condition} then update set

            tracking_status = 'ACTIVE',

            priority = 1,

            manual_tracking =
                t.manual_tracking
                or s.manual_tracking,

            tracking_until = case
                when t.manual_tracking
                    or s.manual_tracking
                    then null

                else greatest(
                    t.tracking_until,
                    s.tracking_until
                )
            end,

            last_seen_at =
                {last_seen_at},

            warlog_next_fetch_at = case
                when t.warlog_next_fetch_at is null
                    then s.requested_at

                else t.warlog_next_fetch_at
            end,

            currentwar_next_fetch_at = case
                when t.currentwar_next_fetch_at is null
                    then s.requested_at

                else t.currentwar_next_fetch_at
            end,

            updated_at =
                {updated_at}

        when not matched then insert (
            clan_tag,
            tracking_status,
            priority,
            discovery_source,
            first_seen_at,
            last_seen_at,
            tracking_until,
            manual_tracking,
            warlog_next_fetch_at,
            currentwar_next_fetch_at,
            updated_at
        )

        values (
            s.clan_tag,
            'ACTIVE',
            1,
            s.discovery_source,
            s.requested_at,
            s.requested_at,

            case
                when s.manual_tracking then null
                else s.tracking_until
            end,

            s.manual_tracking,
            s.requested_at,
            s.requested_at,
            s.requested_at
        )
    """


def load_tags(tags=None, seeds=None):
    candidates = list(tags or [])

    for path in seeds or []:
        content = path.read_text(encoding="utf-8-sig")

        candidates.extend(
            value
            for value in re.split(r"[,;\s]+", content)
            if value
        )

    normalized = sorted({
        normalize_tag(tag, strict=True)
        for tag in candidates
    })

    if not normalized:
        raise ValueError("No se han proporcionado clanes")

    return normalized


def cwl_recovery_enabled():
    return os.getenv("COC_CWL_RECOVERY_ENABLED", "false").strip().lower() == "true"


def activate_clans(tags, manual=False, execute=False, recovery="both",
                   months_from=None, months_to=None):
    if recovery not in {"both", "normal", "cwl"}:
        raise ValueError("Modalidad de recuperación no válida")
    if isinstance(tags, str):
        tags = [tags]

    tags = load_tags(tags)

    statement = build_merge(tags, manual)

    print("Clanes únicos:", len(tags))

    for tag in tags:
        print(" -", tag)

    print("Estado: ACTIVE")
    print("Prioridad: 1")

    print(
        "Seguimiento:",
        "Indefinido" if manual
        else f"Al menos {USER_TRACKING_DAYS} días",
    )

    if not execute:
        print(
            "Modo inspección. "
            "No se ha modificado Databricks."
        )
        return

    if recovery != "cwl":
        result = execute_sql(statement)

        print("Resultado MERGE:", result)
    else:
        print("Solo recuperación CWL: el seguimiento no se modifica.")

    from scripts.tracking.recovery_requests import register_requests

    if recovery in {"both", "normal"}:
        register_requests(tags, months_from=months_from, months_to=months_to)

    if recovery in {"both", "cwl"}:
        if cwl_recovery_enabled():
            from scripts.tracking.recovery_requests import (
                reopen_request_sql,
            )

            for tag in tags:
                if months_from or months_to:
                    execute_sql(reopen_request_sql(
                        tag, kind="cwl", months_from=months_from, months_to=months_to,
                    ))
            register_requests(tags, months_from=months_from, months_to=months_to, kind="cwl")
        else:
            print("Aviso: recuperación CWL deshabilitada (COC_CWL_RECOVERY_ENABLED)")


def activate_clan(tag, manual=False, execute=False):
    return activate_clans(
        [tag],
        manual=manual,
        execute=execute,
    )


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--tag",
        action="append",
        default=[],
        help="Tag del clan. Puede repetirse.",
    )

    parser.add_argument(
        "--seeds",
        type=Path,
        action="append",
        default=[],
        help="Fichero TXT con tags de clanes.",
    )

    parser.add_argument(
        "--manual",
        action="store_true",
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    parser.add_argument(
        "--recovery",
        choices=["both", "normal", "cwl"],
        default="both",
        help="Modalidad de recuperación a registrar",
    )

    parser.add_argument(
        "--months-from",
        help="Primer mes cerrado a recuperar (YYYY-MM); amplía la ventana manualmente",
    )

    parser.add_argument(
        "--months-to",
        help="Último mes cerrado a recuperar (YYYY-MM)",
    )

    args = parser.parse_args()

    try:
        tags = load_tags(args.tag, args.seeds)

        activate_clans(
            tags,
            manual=args.manual,
            execute=args.execute,
            recovery=args.recovery,
            months_from=args.months_from,
            months_to=args.months_to,
        )

    except Exception as error:
        parser.exit(
            1,
            f"Error activando clanes: {error}\n",
        )


if __name__ == "__main__":
    main()
