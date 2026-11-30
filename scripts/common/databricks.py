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


def run_job(
    job_id,
    parameters=None,
    timeout_minutes=60,
    idempotency_token=None,
):
    from datetime import timedelta

    from databricks.sdk.service.jobs import RunResultState

    if not job_id:
        raise ValueError("Identificador de job no configurado")

    client = WorkspaceClient()

    print(f"Ejecutando job: {job_id}", flush=True)

    options = {
        "job_id": int(job_id),
    }

    if parameters is not None:
        options["job_parameters"] = parameters

    if idempotency_token:
        options["idempotency_token"] = idempotency_token

    waiter = client.jobs.run_now(**options)

    run = waiter.result(
        timeout=timedelta(minutes=timeout_minutes)
    )

    print(f"Run ID: {run.run_id}")

    if run.run_page_url:
        print(f"Ejecución: {run.run_page_url}")

    if (
        run.state is None
        or run.state.result_state != RunResultState.SUCCESS
    ):
        raise RuntimeError(
            f"Job {job_id} no completado correctamente: "
            f"{run.state}"
        )

    print("Resultado: SUCCESS")

    return run
