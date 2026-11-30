
#!/usr/bin/env python3
"""Gestiona el seguimiento operacional de clanes."""

import argparse
import os
import re

from time import sleep, monotonic
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState
from dotenv import load_dotenv


load_dotenv(
    Path(__file__).resolve().parents[1]
    / "infra"
    / "n8n"
    / ".env"
)

CATALOG = os.getenv(
    "COC_DATABRICKS_CATALOG",
    "dev_coc",
)

WAREHOUSE_ID = os.getenv(
    "COC_DATABRICKS_WAREHOUSE_ID"
)

ENDPOINTS = {
    "warlog",
    "currentwar",
}

def execute_sql(statement):
    if not WAREHOUSE_ID:
        raise ValueError(
            "Falta COC_DATABRICKS_WAREHOUSE_ID"
        )

    client = WorkspaceClient()

    api = client.statement_execution

    response = api.execute_statement(
        warehouse_id=WAREHOUSE_ID,
        statement=statement,
        wait_timeout="30s",
    )

    statement_id = response.statement_id
    deadline = monotonic() + 300

    while response.status.state in {
        StatementState.PENDING,
        StatementState.RUNNING,
    }:
        if monotonic() >= deadline:
            api.cancel_execution(statement_id)

            raise TimeoutError(
                "La consulta ha superado los 5 minutos"
            )

        sleep(2)

        response = api.get_statement(statement_id)

    if response.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(
            f"Consulta fallida: {response.status}"
        )

    rows = []

    if response.result:
        rows.extend(response.result.data_array or [])

        chunk_index = response.result.next_chunk_index

        while chunk_index is not None:
            chunk = api.get_statement_result_chunk_n(
                statement_id,
                chunk_index,
            )

            rows.extend(chunk.data_array or [])

            chunk_index = chunk.next_chunk_index

    return rows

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
