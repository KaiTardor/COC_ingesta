
#!/usr/bin/env python3
"""Activa o reactiva el seguimiento de un clan."""

import argparse
import re

from scripts.gestionar_tracking import (
    CATALOG,
    execute_sql,
)


USER_TRACKING_DAYS = 30


def normalize_tag(value):
    tag = value.strip().upper().lstrip("#")

    if not re.fullmatch(r"[0289PYLQGRJCUV]+", tag):
        raise ValueError(
            f"Tag de clan no válido: {value}"
        )

    return "#" + tag


def build_merge(tag, manual=False):
    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        CATALOG,
    ):
        raise ValueError("Catálogo no válido")

    tag = normalize_tag(tag)

    source = "MANUAL" if manual else "USER"
    manual_sql = "true" if manual else "false"

    return f"""
        merge into
            {CATALOG}.control.clan_tracking t

        using (
            select
                '{tag}' as clan_tag,
                '{source}' as discovery_source,
                {manual_sql} as manual_tracking,
                current_timestamp() as requested_at,
                current_timestamp()
                    + interval {USER_TRACKING_DAYS} days
                    as tracking_until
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


def activate_clan(tag, manual=False, execute=False):
    tag = normalize_tag(tag)

    statement = build_merge(
        tag,
        manual,
    )

    print(f"Clan: {tag}")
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


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--tag",
        required=True,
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
        activate_clan(
            args.tag,
            manual=args.manual,
            execute=args.execute,
        )

    except Exception as error:
        parser.exit(
            1,
            f"Error activando clan: {error}\n",
        )


if __name__ == "__main__":
    main()
