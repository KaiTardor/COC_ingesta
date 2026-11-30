
#!/usr/bin/env python3
"""Actualiza el seguimiento a partir de las consultas realizadas."""

import argparse
import re

from datetime import datetime, timedelta, timezone
from pathlib import Path

from scripts.common.config import (
    CATALOG,
    ENDPOINTS,
    WARLOG_INTERVAL,
    CURRENTWAR_INTERVAL,
    INACCESSIBLE_INTERVAL,
    ERROR_INTERVAL,
    WAR_END_MARGIN,
)

from scripts.common.databricks import execute_sql

from scripts.common.files import read_json

from scripts.common.calendar import months_to_process
from scripts.common.config import MONTH_GRACE_DAYS


def parse_timestamp(value):
    timestamp = datetime.fromisoformat(value)

    if timestamp.tzinfo is None:
        raise ValueError(
            "Fecha sin zona horaria"
        )

    return timestamp.astimezone(timezone.utc)


def read_warlog_attempts(root):
    attempts = []

    for path in sorted(
        (root / "intentos").glob("*.json")
    ):
        record = read_json(path)
        coverage = record["coverage"]

        attempts.append({
            "clan_tag": coverage["clan_tag"],
            "fetched_at_utc": record["fetched_at_utc"],
            "status": coverage["status"],
            "war_state": None,
            "war_end_at": None,
        })

    return attempts


def read_currentwar_attempts(root):
    attempts = []

    for path in sorted(
        (root / "_coverage").glob("*.json")
    ):
        for record in read_json(path):
            war_id = record.get("war_id")

            war_end_at = (
                war_id.split("|", 1)[0]
                if war_id
                else None
            )

            attempts.append({
                "clan_tag": record["clan_tag"],
                "fetched_at_utc": record["fetched_at_utc"],
                "status": record["status"],
                "war_state": record.get("war_state"),
                "war_end_at": war_end_at,
            })

    return attempts


def read_multimonth_attempts(root, months):
    attempts = []

    for month in sorted(set(months)):
        directory = root / month

        if not directory.is_dir():
            print(f"{month}: sin capturas disponibles")
            continue

        observations = read_warlog_attempts(directory)

        print(
            f"{month}: "
            f"{len(observations)} intentos disponibles"
        )

        attempts.extend(observations)

    return attempts


def latest_attempts(attempts):
    selected = {}

    for attempt in attempts:
        tag = attempt["clan_tag"]

        timestamp = parse_timestamp(
            attempt["fetched_at_utc"]
        )

        previous = selected.get(tag)

        if previous is None or timestamp > previous[0]:
            selected[tag] = (
                timestamp,
                attempt,
            )

    return [
        attempt
        for _, attempt in selected.values()
    ]


def next_fetch(endpoint, attempt):
    fetched_at = parse_timestamp(
        attempt["fetched_at_utc"]
    )

    status = attempt["status"]

    if status in {"http_403", "http_404"}:
        return fetched_at + INACCESSIBLE_INTERVAL

    if status != "ok":
        return fetched_at + ERROR_INTERVAL

    if endpoint == "warlog":
        return fetched_at + WARLOG_INTERVAL

    next_at = fetched_at + CURRENTWAR_INTERVAL

    if (
        attempt["war_state"] in {
            "preparation",
            "inWar",
        }
        and attempt["war_end_at"]
    ):
        end_at = parse_timestamp(
            attempt["war_end_at"]
        )

        final_check = end_at + WAR_END_MARGIN

        if final_check > fetched_at:
            next_at = min(
                next_at,
                final_check,
            )

        else:
            next_at = (
                fetched_at + timedelta(minutes=15)
            )

    return next_at


def sql_timestamp(value):
    if value is None:
        return "cast(null as timestamp)"

    if isinstance(value, str):
        value = parse_timestamp(value)

    return (
        "cast('"
        + value.isoformat()
        + "' as timestamp)"
    )


def build_merge(endpoint, attempts):
    if endpoint not in ENDPOINTS:
        raise ValueError("Endpoint no válido")

    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        CATALOG,
    ):
        raise ValueError("Catálogo no válido")

    values = []

    for attempt in attempts:
        tag = attempt["clan_tag"]
        status = attempt["status"]

        if not re.fullmatch(r"#[A-Z0-9]+", tag):
            raise ValueError(f"Tag no válido: {tag}")

        if not re.fullmatch(
            r"ok|error|http_[0-9]{3}",
            status,
        ):
            raise ValueError(
                f"Estado no válido: {status}"
            )

        fetched_at = sql_timestamp(
            attempt["fetched_at_utc"]
        )

        next_at = sql_timestamp(
            next_fetch(endpoint, attempt)
        )

        war_end = sql_timestamp(
            attempt.get("war_end_at")
        )

        values.append(
            f"('{tag}', '{status}', "
            f"{fetched_at}, {next_at}, {war_end})"
        )

    if not values:
        raise ValueError("No hay intentos")

    rows_sql = ",\n".join(values)

    currentwar_update = ""

    if endpoint == "currentwar":
        currentwar_update = """
            current_war_end_at = case
                when s.status = 'ok'
                then s.war_end_at
                else t.current_war_end_at
            end,
        """

    return f"""
        merge into {CATALOG}.control.clan_tracking t

        using (
            select *
            from values
                {rows_sql}
            as attempts (
                clan_tag,
                status,
                fetched_at,
                next_fetch_at,
                war_end_at
            )
        ) s

        on t.clan_tag = s.clan_tag

        when matched and (
            t.{endpoint}_last_attempt_at is null
            or s.fetched_at >
                t.{endpoint}_last_attempt_at
        )

        then update set
            {endpoint}_last_attempt_at =
                s.fetched_at,

            {endpoint}_last_status =
                s.status,

            {endpoint}_last_success_at = case
                when s.status = 'ok'
                then s.fetched_at
                else t.{endpoint}_last_success_at
            end,

            {endpoint}_next_fetch_at =
                s.next_fetch_at,

            {currentwar_update}

            updated_at = current_timestamp()
    """


def update_tracking(endpoint, attempts, execute=False):
    selected = latest_attempts(attempts)

    if not selected:
        print("No hay intentos que procesar.")
        return

    print(f"Endpoint: {endpoint}")
    print(f"Clanes procesados: {len(selected)}")

    for attempt in selected:
        scheduled_at = next_fetch(
            endpoint,
            attempt,
        )

        print(
            f"{attempt['clan_tag']} | "
            f"{attempt['status']} | "
            f"próxima consulta: "
            f"{scheduled_at.isoformat()}"
        )

    if not execute:
        print(
            "Modo inspección. "
            "No se ha modificado Databricks."
        )
        return

    statement = build_merge(
        endpoint,
        selected,
    )

    result = execute_sql(statement)

    print("Resultado MERGE:", result)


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
        "--root",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    seasons = parser.add_mutually_exclusive_group()

    seasons.add_argument(
        "--auto-month",
        action="store_true",
    )

    seasons.add_argument(
        "--month",
        action="append",
    )

    args = parser.parse_args()

    try:
        if not args.root.is_dir():
            raise ValueError(
                f"No existe {args.root}"
            )

        if args.endpoint == "warlog":
            if args.auto_month or args.month:
                months = args.month or months_to_process(
                    grace_days=MONTH_GRACE_DAYS
                )

                attempts = read_multimonth_attempts(
                    args.root,
                    months,
                )

            else:
                attempts = read_warlog_attempts(
                    args.root
                )

        else:
            if args.auto_month or args.month:
                raise ValueError(
                    "Currentwar utiliza una raíz común "
                    "independiente de la temporada"
                )

            attempts = read_currentwar_attempts(
                args.root
            )

        update_tracking(
            args.endpoint,
            attempts,
            args.execute,
        )

    except Exception as error:
        parser.exit(
            1,
            f"Error actualizando tracking: {error}\n",
        )


if __name__ == "__main__":
    main()
