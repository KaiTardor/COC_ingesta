
#!/usr/bin/env python3
"""Activa o reactiva el seguimiento de clanes."""

import argparse
import re
from pathlib import Path

from scripts.common.config import (
    CATALOG,
    USER_TRACKING_DAYS,
)

from scripts.common.databricks import execute_sql

from scripts.common.api import normalize_tag


def build_merge(tags, manual=False):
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

    values = ", ".join(
        f"('{tag}')" for tag in tags
    )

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
                current_timestamp() as requested_at,
                current_timestamp()
                    + interval {USER_TRACKING_DAYS} days
                    as tracking_until
            from values {values} as seeds(clan_tag)
        ) s

        on t.clan_tag = s.clan_tag

        when matched then update set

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
                s.requested_at,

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
                s.requested_at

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


def activate_clans(tags, manual=False, execute=False):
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

    result = execute_sql(statement)

    print("Resultado MERGE:", result)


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

    args = parser.parse_args()

    try:
        tags = load_tags(args.tag, args.seeds)

        activate_clans(
            tags,
            manual=args.manual,
            execute=args.execute,
        )

    except Exception as error:
        parser.exit(
            1,
            f"Error activando clanes: {error}\n",
        )


if __name__ == "__main__":
    main()
