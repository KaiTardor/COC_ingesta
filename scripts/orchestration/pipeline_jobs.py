"""Ejecución recuperable de jobs de Databricks."""

from scripts.common.config import (
    CATALOG,
    BRONZE_JOB_ID,
    DBT_JOB_ID,
    JOB_TIMEOUT_MINUTES,
)

from scripts.common.databricks import (
    submit_job,
    wait_job,
    get_job_run,
    job_outcome,
)

from scripts.orchestration.pipeline_state import (
    get_batch,
    get_batches,
    get_run,
    job_token,
    prepare_bronze_attempt,
    prepare_dbt_attempt,
    save_bronze_run_id,
    save_dbt_run_id,
    retry_bronze_attempt,
    retry_dbt_attempt,
)

from scripts.orchestration.ejecutar_dbt import SCOPES


def execute_bronze(
    season,
    batch,
    retry_failed=False,
    stop_after=None,
):
    record = get_batch(season, batch)

    if record is None:
        raise ValueError("Lote no registrado")

    if record["stage"] in {
        "BRONZE_LOADED",
        "DBT_BUILT",
    }:
        print("Bronze ya completado.")
        return record["bronze_run_id"]

    if record["stage"] != "UPLOADED":
        raise RuntimeError("Lote todavía no transferido")

    attempt = prepare_bronze_attempt(
        season,
        batch,
    )

    run_id = record["bronze_run_id"]

    if run_id is not None and retry_failed:
        outcome = job_outcome(get_job_run(run_id))

        if outcome == "FAILED":
            attempt = retry_bronze_attempt(
                season,
                batch,
            )

            run_id = None

    if run_id is None:
        token = job_token(
            "bronze",
            season,
            batch,
            attempt,
        )

        run_id = submit_job(
            BRONZE_JOB_ID,
            {
                "catalog": CATALOG,
                "season": season,
                "batch": batch,
            },
            token,
        )

        from scripts.orchestration.checkpoints import checkpoint

        checkpoint(
            "BRONZE_SUBMITTED",
            stop_after,
        )

        save_bronze_run_id(
            season,
            batch,
            attempt,
            run_id,
        )

    else:
        print(f"Recuperando Bronze: {run_id}")

    wait_job(
        int(run_id),
        timeout_minutes=JOB_TIMEOUT_MINUTES,
    )

    return int(run_id)


def execute_dbt(run_id, retry_failed=False):
    record = get_run(run_id)

    if record["stage"] in {
        "DBT_BUILT",
        "COMPLETED",
    }:
        print("dbt ya completado.")
        return record["dbt_run_id"]

    if record["stage"] != "BRONZE_LOADED":
        raise RuntimeError("Bronze todavía no completado")

    batches = get_batches(run_id)

    if not batches:
        print("Ciclo sin lotes. Se omite dbt.")
        return None

    if any(
        batch["stage"] not in {
            "BRONZE_LOADED",
            "DBT_BUILT",
        }
        for batch in batches
    ):
        raise RuntimeError(
            "Existen lotes pendientes de Bronze"
        )

    attempt = prepare_dbt_attempt(run_id)

    dbt_run_id = record["dbt_run_id"]

    if dbt_run_id is not None and retry_failed:
        outcome = job_outcome(
            get_job_run(dbt_run_id)
        )

        if outcome == "FAILED":
            attempt = retry_dbt_attempt(run_id)

            dbt_run_id = None

    if dbt_run_id is None:
        token = job_token(
            "dbt",
            run_id,
            attempt,
        )

        dbt_run_id = submit_job(
            DBT_JOB_ID,
            {
                "build_args": SCOPES[
                    record["dbt_scope"]
                ],
            },
            token,
        )

        save_dbt_run_id(
            run_id,
            attempt,
            dbt_run_id,
        )

    else:
        print(f"Recuperando dbt: {dbt_run_id}")

    wait_job(
        int(dbt_run_id),
        timeout_minutes=JOB_TIMEOUT_MINUTES,
    )

    return int(dbt_run_id)
