"""Gestión de temporadas y fechas UTC."""

from datetime import datetime, timedelta, timezone


def utc_now():
    return datetime.now(timezone.utc)


def as_utc(value=None):
    if value is None:
        return utc_now()

    if value.tzinfo is None:
        raise ValueError("La fecha debe incluir zona horaria")

    return value.astimezone(timezone.utc)


def current_month(now=None):
    return as_utc(now).strftime("%Y-%m")


def previous_month(now=None):
    now = as_utc(now)

    first_day = now.replace(day=1)

    previous = first_day - timedelta(days=1)

    return previous.strftime("%Y-%m")


def months_to_process(now=None, grace_days=7):
    if not 0 <= grace_days <= 31:
        raise ValueError("Periodo de revisión no válido")

    now = as_utc(now)

    months = [current_month(now)]

    if now.day <= grace_days:
        months.insert(0, previous_month(now))

    return months


def parse_api_time(value):
    fmt = (
        "%Y%m%dT%H%M%S.%fZ"
        if "." in value
        else "%Y%m%dT%H%M%SZ"
    )

    return datetime.strptime(
        value,
        fmt,
    ).replace(tzinfo=timezone.utc)


def war_month(end_time):
    return parse_api_time(end_time).strftime("%Y-%m")
