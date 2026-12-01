"""Utilidades compartidas de conexión a Databricks."""

from time import sleep, monotonic

from requests.exceptions import (
    Timeout,
    ConnectionError,
)

from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config
from databricks.sdk.service.sql import StatementState

from scripts.common.config import WAREHOUSE_ID


def retry_http(operation, *args, **kwargs):
    """Reintentar únicamente operaciones seguras o idempotentes."""

    for attempt in range(1, 4):
        try:
            return operation(*args, **kwargs)

        except (Timeout, ConnectionError) as error:
            if attempt == 3:
                raise

            delay = 5 * attempt

            print(
                f"Error HTTP temporal ({attempt}/3): {error}. "
                f"Reintentando en {delay}s.",
                flush=True,
            )

            sleep(delay)


def workspace_client():
    return WorkspaceClient(
        config=Config(
            http_timeout_seconds=180,
        ),
    )


def execute_sql(statement):
    if not WAREHOUSE_ID:
        raise ValueError(
            "Falta COC_DATABRICKS_WAREHOUSE_ID"
        )

    client = workspace_client()

    api = client.statement_execution

    execute = api.execute_statement

    if statement.lstrip().lower().startswith("select "):
        response = retry_http(
            execute,
            warehouse_id=WAREHOUSE_ID,
            statement=statement,
            wait_timeout="0s",
        )
    else:
        response = execute(
            warehouse_id=WAREHOUSE_ID,
            statement=statement,
            wait_timeout="0s",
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

        response = retry_http(
            api.get_statement,
            statement_id,
        )

    if response.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(
            f"Consulta fallida: {response.status}"
        )

    rows = []

    if response.result:
        rows.extend(response.result.data_array or [])

        chunk_index = response.result.next_chunk_index

        while chunk_index is not None:
            chunk = retry_http(
                api.get_statement_result_chunk_n,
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

    client = workspace_client()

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


def submit_job(job_id, parameters, token):
    if not job_id:
        raise ValueError("Job no configurado")

    if not token or len(token) > 64:
        raise ValueError("Token de idempotencia no válido")

    client = workspace_client()

    waiter = retry_http(
        client.jobs.run_now,
        job_id=int(job_id),
        job_parameters=parameters,
        idempotency_token=token,
    )

    run_id = waiter.response.run_id

    if run_id is None:
        raise RuntimeError(
            "Databricks no devolvió un Run ID"
        )

    print(f"Run ID: {run_id}", flush=True)

    return int(run_id)


def get_job_run(run_id):
    client = workspace_client()

    return retry_http(
        client.jobs.get_run,
        run_id=int(run_id),
    )


def job_outcome(run):
    if run.state is None:
        return "UNKNOWN"

    lifecycle = run.state.life_cycle_state
    result = run.state.result_state

    lifecycle = getattr(lifecycle, "value", lifecycle)
    result = getattr(result, "value", result)

    terminal = {
        "TERMINATED",
        "SKIPPED",
        "INTERNAL_ERROR",
    }

    if lifecycle not in terminal:
        return "PENDING"

    if result == "SUCCESS":
        return "SUCCESS"

    if result is None and lifecycle == "TERMINATED":
        return "UNKNOWN"

    return "FAILED"


def wait_job(run_id, timeout_minutes=60):
    deadline = monotonic() + timeout_minutes * 60

    while True:
        run = get_job_run(run_id)

        outcome = job_outcome(run)

        if outcome == "SUCCESS":
            print(
                f"Run {run_id}: SUCCESS",
                flush=True,
            )

            return run

        if outcome == "FAILED":
            raise RuntimeError(
                f"Run {run_id}: {run.state}"
            )

        if monotonic() >= deadline:
            raise TimeoutError(
                f"Resultado desconocido del run {run_id}. "
                "Debe recuperarse la misma ejecución."
            )

        sleep(15)
