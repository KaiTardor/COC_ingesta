"""Utilidades compartidas de conexión a Databricks."""

from time import sleep, monotonic

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

from scripts.common.config import WAREHOUSE_ID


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
