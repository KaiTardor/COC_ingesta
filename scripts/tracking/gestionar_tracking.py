
#!/usr/bin/env python3
"""Gestiona el seguimiento operacional de clanes."""

import argparse
import re



from scripts.common.config import (
    CATALOG,
    ENDPOINTS,
)

from scripts.common.databricks import execute_sql


def pending_clans(endpoint, limit=0):
    if endpoint not in ENDPOINTS:
        raise ValueError("Endpoint no válido")

    if limit < 0:
        raise ValueError("Límite no válido")

    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        CATALOG,
    ):
        raise ValueError("Catálogo no válido")

    limit_clause = f"limit {limit}" if limit else ""

    statement = f"""
        select clan_tag
        from {CATALOG}.control.clan_tracking
        where tracking_status = 'ACTIVE'
            and (
                manual_tracking = true
                or tracking_until > current_timestamp()
            )
            and (
                {endpoint}_next_fetch_at is null
                or {endpoint}_next_fetch_at <= current_timestamp()
            )
        order by
            priority asc,
            {endpoint}_next_fetch_at asc nulls first,
            last_activity_at desc nulls last,
            clan_tag asc
        {limit_clause}
    """

    rows = execute_sql(statement)

    return [row[0] for row in rows]


def cwl_tracked_clans(limit=0):
    """Devuelve los clanes con seguimiento efectivo para CWL."""

    if limit < 0:
        raise ValueError("Límite no válido")

    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        CATALOG,
    ):
        raise ValueError("Catálogo no válido")

    limit_clause = f"limit {limit}" if limit else ""

    statement = f"""
        select clan_tag
        from {CATALOG}.control.clan_tracking
        where tracking_status = 'ACTIVE'
            and (
                manual_tracking = true
                or tracking_until > current_timestamp()
            )
        order by
            priority asc,
            last_activity_at desc nulls last,
            clan_tag asc
        {limit_clause}
    """

    rows = execute_sql(statement)

    return [row[0] for row in rows]


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--endpoint",
        choices=sorted(ENDPOINTS),
        required=True,
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=0,
    )

    parser.add_argument(
        "--count-only",
        action="store_true",
    )

    args = parser.parse_args()

    try:
        tags = pending_clans(
            args.endpoint,
            args.limit,
        )

        if args.count_only:
            print(len(tags))
        else:
            for tag in tags:
                print(tag)

    except Exception as error:
        parser.exit(
            1,
            f"Error de seguimiento: {error}\n",
        )


if __name__ == "__main__":
    main()
