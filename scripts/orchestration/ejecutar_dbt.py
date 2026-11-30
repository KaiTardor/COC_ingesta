"""Ejecuta las transformaciones dbt mediante Databricks Jobs."""

import argparse

from scripts.common.config import (
    DBT_JOB_ID,
    JOB_TIMEOUT_MINUTES,
)

from scripts.common.databricks import run_job


SCOPES = {
    "full": '--select "*"',
    "normal_wars_daily": "--selector normal_wars_daily",
    "cwl_monthly": "--selector cwl_monthly",
}


def process_dbt(scope, execute=False):
    if scope not in SCOPES:
        raise ValueError(f"Ámbito no válido: {scope}")

    if not DBT_JOB_ID:
        raise ValueError(
            "Falta COC_DATABRICKS_DBT_JOB_ID"
        )

    parameters = {
        "build_args": SCOPES[scope],
    }

    print("Job dbt:", DBT_JOB_ID)
    print("Ámbito:", scope)
    print("Comando:", f"dbt build {SCOPES[scope]}")

    if not execute:
        print(
            "Modo inspección. "
            "No se ha ejecutado ningún job."
        )
        return

    return run_job(
        DBT_JOB_ID,
        parameters=parameters,
        timeout_minutes=JOB_TIMEOUT_MINUTES,
    )


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--scope",
        choices=SCOPES,
        required=True,
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    args = parser.parse_args()

    try:
        process_dbt(
            args.scope,
            execute=args.execute,
        )

    except Exception as error:
        parser.exit(
            1,
            f"Error ejecutando dbt: {error}\n",
        )


if __name__ == "__main__":
    main()
