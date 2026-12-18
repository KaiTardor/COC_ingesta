"""Registro persistente de solicitudes de recuperación histórica.

Las restricciones de unicidad no se confían (Databricks las trata como
informativas); el registro es idempotente mediante MERGE INTO con
condición ON t.clan_tag = src.clan_tag y DO NOTHING cuando ya existe.
"""

from scripts.common.config import CATALOG


TABLE = f"{CATALOG}.control.clan_war_recovery_requests"


def registration_sql(clan_tag, months_from, months_to=None, max_requests=3000,
                     max_429_retries=2, priority=1):
    request_id = f"chw-{clan_tag[1:].upper()}"

    return f"""
MERGE INTO {TABLE} t
USING (
    SELECT
        '{request_id}' AS request_id,
        '{clan_tag}' AS clan_tag,
        'QUEUED' AS request_status,
        'pending' AS recovery_status,
        {priority} AS priority,
        null AS not_before_at,
        current_timestamp() AS activation_started_at,
        '{months_from}' AS months_from,
        {f"'{months_to}'" if months_to else "null"} AS months_to,
        {max_requests} AS max_requests,
        {max_429_retries} AS max_429_retries,
        null AS warlog_from,
        0 AS attempt_count,
        null AS last_attempt_at,
        null AS next_attempt_at,
        null AS last_error_code,
        null AS last_error_message,
        null AS run_id,
        null AS claim_expires_at,
        null AS last_recovered_month,
        current_timestamp() AS created_at,
        current_timestamp() AS updated_at
) src
ON t.clan_tag = src.clan_tag
WHEN MATCHED THEN DO NOTHING
WHEN NOT MATCHED THEN INSERT (
    request_id, clan_tag, request_status, recovery_status, priority,
    activation_started_at, months_from, max_requests, max_429_retries,
    attempt_count, created_at, updated_at
) VALUES (
    src.request_id, src.clan_tag, src.request_status, src.recovery_status,
    src.priority, src.activation_started_at, src.months_from,
    src.max_requests, src.max_429_retries, src.attempt_count,
    src.created_at, src.updated_at
);
"""


def register_request(clan_tag, months_from, months_to=None, max_requests=3000,
                     max_429_retries=2, priority=1):
    """Registra la solicitud si aún no existe (idempotente por clan)."""

    sql = registration_sql(
        clan_tag,
        months_from,
        months_to=months_to,
        max_requests=max_requests,
        max_429_retries=max_429_retries,
        priority=priority,
    )

    from scripts.common.databricks import execute_sql

    execute_sql(sql)
    return True


def claim_requests(limit=5):
    """Reclama hasta limit solicitudes QUEUED (dos pasos, sin duplicados)."""

    select_sql = f"""
    SELECT request_id
    FROM {TABLE}
    WHERE request_status = 'QUEUED'
    ORDER BY priority, request_id
    LIMIT {int(limit)}
    """

    create_sql = f"CREATE OR REPLACE TEMPORARY TABLE claimed_requests AS {select_sql}"

    update_sql = f"""
    UPDATE {TABLE}
    SET request_status = 'RUNNING',
        recovery_status = 'in_progress',
        updated_at = current_timestamp()
    WHERE request_id IN (SELECT request_id FROM claimed_requests)
      AND request_status = 'QUEUED'
    """

    return create_sql, update_sql


def set_running(request_id, run_id, claim_expires_at):
    return f"""
    UPDATE {TABLE}
    SET request_status = 'RUNNING',
        recovery_status = 'in_progress',
        run_id = '{run_id}',
        claim_expires_at = '{claim_expires_at}',
        updated_at = current_timestamp()
    WHERE request_id = '{request_id}'
      AND request_status = 'QUEUED'
    """


def complete_request(request_id, recovery_status, last_recovered_month=None):
    return f"""
    UPDATE {TABLE}
    SET request_status = 'DONE',
        recovery_status = '{recovery_status}',
        last_recovered_month = {f"'{last_recovered_month}'" if last_recovered_month else "null"},
        updated_at = current_timestamp()
    WHERE request_id = '{request_id}'
      AND request_status = 'RUNNING'
    """


def expire_request(request_id, error_code=None, error_message=None):
    return f"""
    UPDATE {TABLE}
    SET request_status = 'EXPIRED',
        recovery_status = 'temporary_failure',
        last_error_code = {f"'{error_code}'" if error_code else "null"},
        last_error_message = {f"'{error_message}'" if error_message else "null"},
        updated_at = current_timestamp()
    WHERE request_id = '{request_id}'
      AND request_status = 'RUNNING'
    """


def register_requests(tags, months_from="2026-09", max_requests=3000,
                      max_429_retries=2, priority=1):
    """Registra una solicitud por tag (idempotente por clan)."""

    for tag in dict.fromkeys(tags):
        register_request(
            tag,
            months_from,
            max_requests=max_requests,
            max_429_retries=max_429_retries,
            priority=priority,
        )


def release_expired_requests():
    """Libera las solicitudes RUNNING cuya ventana de procesamiento venció."""

    return f"""
    UPDATE {TABLE}
    SET request_status = 'QUEUED',
        recovery_status = 'pending',
        run_id = null,
        claim_expires_at = null,
        updated_at = current_timestamp()
    WHERE request_status = 'RUNNING'
      AND claim_expires_at IS NOT NULL
      AND claim_expires_at < current_timestamp()
    """


def reopen_request_sql(clan_tag):
    """SQL para reabrir una solicitud DONE/EXPIRED (el clan puede volver
    a pedir recuperación). Conserva last_recovered_month; los meses
    ya recuperados se filtran al reclamar."""

    return f"""
    UPDATE {TABLE}
    SET request_status = 'QUEUED',
        recovery_status = 'pending',
        updated_at = current_timestamp()
    WHERE clan_tag = '{clan_tag}'
      AND request_status IN ('DONE', 'EXPIRED')
    """
