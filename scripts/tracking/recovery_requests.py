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
WHEN MATCHED THEN UPDATE SET t.updated_at = t.updated_at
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


CLAIM_COLUMNS = (
    "request_id",
    "clan_tag",
    "months_from",
    "months_to",
    "max_requests",
    "max_429_retries",
    "last_recovered_month",
)

MAX_REQUEST_ATTEMPTS = 3


def claim_sql(limit, run_id, claim_expires_at):
    """Reclama hasta limit solicitudes QUEUED en una sola sentencia.

    El UPDATE exterior repite la condición request_status = 'QUEUED',
    de modo que una reclamación concurrente de las mismas filas no las
    duplica (Delta serializa las escrituras; la perdedora debe
    reintentarse).
    """

    return f"""
    UPDATE {TABLE}
    SET request_status = 'RUNNING',
        recovery_status = 'in_progress',
        run_id = '{run_id}',
        claim_expires_at = '{claim_expires_at}',
        attempt_count = coalesce(attempt_count, 0) + 1,
        last_attempt_at = current_timestamp(),
        updated_at = current_timestamp()
    WHERE request_id IN (
        SELECT request_id
        FROM {TABLE}
        WHERE request_status = 'QUEUED'
          AND (not_before_at IS NULL OR not_before_at <= current_timestamp())
        ORDER BY priority, request_id
        LIMIT {int(limit)}
    )
      AND request_status = 'QUEUED'
    """


def claimed_rows_sql(run_id):
    return f"""
    SELECT {", ".join(CLAIM_COLUMNS)}
    FROM {TABLE}
    WHERE run_id = '{run_id}'
      AND request_status = 'RUNNING'
    ORDER BY priority, request_id
    """


def claim_requests(limit=1, run_id=None, claim_expires_at=None):
    """Ejecuta la reclamación y devuelve las filas reclamadas."""

    if not run_id or not claim_expires_at:
        raise ValueError("La reclamación requiere run_id y caducidad")

    from scripts.common.databricks import execute_sql

    execute_sql(claim_sql(limit, run_id, claim_expires_at))

    rows = execute_sql(claimed_rows_sql(run_id))

    return [
        dict(zip(CLAIM_COLUMNS, row))
        for row in rows
    ]


def release_claimed_request_sql(request_id):
    """Devuelve una solicitud reclamada a la cola (fallo al arrancar)."""

    return f"""
    UPDATE {TABLE}
    SET request_status = 'QUEUED',
        recovery_status = 'pending',
        run_id = null,
        claim_expires_at = null,
        updated_at = current_timestamp()
    WHERE request_id = '{request_id}'
      AND request_status = 'RUNNING'
    """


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


RECOVERY_LOOKBACK_MONTHS = 3


def default_month_window(now=None, lookback=RECOVERY_LOOKBACK_MONTHS):
    """Ventana acotada de meses cerrados: (months_from, months_to)."""

    from scripts.common.calendar import previous_month

    if lookback < 1:
        raise ValueError("Lookback no válido")

    last = previous_month(now)
    year, month = map(int, last.split("-"))
    index = year * 12 + month - 1 - (lookback - 1)
    first_year, first_month = divmod(index, 12)

    return f"{first_year:04d}-{first_month + 1:02d}", last


def register_requests(tags, months_from=None, months_to=None, max_requests=3000,
                      max_429_retries=2, priority=1):
    """Registra una solicitud por tag (idempotente por clan).

    Sin rango explícito se registra una ventana acotada de meses cerrados
    (RECOVERY_LOOKBACK_MONTHS); nunca se lanza un backfill global.
    """

    if months_from is None:
        months_from, default_to = default_month_window()
        months_to = months_to or default_to

    for tag in dict.fromkeys(tags):
        register_request(
            tag,
            months_from,
            months_to=months_to,
            max_requests=max_requests,
            max_429_retries=max_429_retries,
            priority=priority,
        )


def release_expired_requests_sql():
    """Libera las solicitudes RUNNING cuya ventana de procesamiento venció.

    Si la solicitud agotó MAX_REQUEST_ATTEMPTS queda EXPIRED (terminal)
    en lugar de volver a la cola; su progreso se conserva en
    last_recovered_month.
    """

    return f"""
    UPDATE {TABLE}
    SET request_status = CASE
            WHEN coalesce(attempt_count, 0) >= {MAX_REQUEST_ATTEMPTS}
                THEN 'EXPIRED'
            ELSE 'QUEUED'
        END,
        recovery_status = CASE
            WHEN coalesce(attempt_count, 0) >= {MAX_REQUEST_ATTEMPTS}
                THEN 'temporary_failure'
            ELSE 'pending'
        END,
        run_id = null,
        claim_expires_at = null,
        updated_at = current_timestamp()
    WHERE request_status = 'RUNNING'
      AND claim_expires_at IS NOT NULL
      AND claim_expires_at < current_timestamp()
    """


def release_expired_requests():
    from scripts.common.databricks import execute_sql

    execute_sql(release_expired_requests_sql())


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


def recovery_due(interval_hours=24):
    """True si hay trabajo en cola y la última recuperación no es reciente.

    Reserva como máximo una ejecución de recuperación por intervalo,
    para que la ingesta ordinaria conserve la prioridad.
    """

    from scripts.common.databricks import execute_sql

    queued = execute_sql(f"""
        SELECT count(*)
        FROM {TABLE}
        WHERE request_status = 'QUEUED'
          AND (not_before_at IS NULL OR not_before_at <= current_timestamp())
    """)

    if not queued or int(queued[0][0]) == 0:
        return False

    recent = execute_sql(f"""
        SELECT count(*)
        FROM {TABLE}
        WHERE last_attempt_at IS NOT NULL
          AND last_attempt_at > current_timestamp() - INTERVAL {int(interval_hours)} HOURS
    """)

    return not recent or int(recent[0][0]) == 0


def finalize_run_request(run_id, recovery_status, last_recovered_month=None):
    """Cierra la solicitud asociada a un run según la cobertura obtenida.

    recovered / inaccessible -> DONE; partial / temporary_failure ->
    QUEUED (queda trabajo) salvo que se agotaran los intentos -> EXPIRED.
    """

    from scripts.common.databricks import execute_sql

    rows = execute_sql(f"""
        SELECT request_id, coalesce(attempt_count, 0)
        FROM {TABLE}
        WHERE run_id = '{run_id}'
          AND request_status = 'RUNNING'
    """)

    if not rows:
        return None

    request_id, attempts = rows[0]
    attempts = int(attempts)

    if recovery_status in {"recovered", "inaccessible"}:
        final_status = "DONE"
    elif attempts >= MAX_REQUEST_ATTEMPTS:
        final_status = "EXPIRED"
    else:
        final_status = "QUEUED"

    execute_sql(f"""
        UPDATE {TABLE}
        SET request_status = '{final_status}',
            recovery_status = '{recovery_status}',
            last_recovered_month = {
                f"'{last_recovered_month}'" if last_recovered_month else "last_recovered_month"
            },
            run_id = null,
            claim_expires_at = null,
            updated_at = current_timestamp()
        WHERE request_id = '{request_id}'
          AND request_status = 'RUNNING'
    """)

    return final_status


def classify_captures(root, months, clan_tag):
    """Clasifica la cobertura de un clan a partir de las capturas del run.

    Devuelve (recovery_status, last_recovered_month). Nunca declara
    recuperación completa si el warlog no alcanza el inicio del mes.
    """

    from scripts.common.files import read_json
    from scripts.export.exportar_warlog_incremental import read_captures

    ok = []
    inaccessible = []
    failed = []
    incomplete = []

    for month in months:
        manifest_path = root / month / "manifest.json"

        if not manifest_path.is_file():
            incomplete.append(month)
            continue

        manifest = read_json(manifest_path)
        tags = {tag.upper() for tag in manifest.get("clan_tags", [])}

        if clan_tag.upper() not in tags:
            incomplete.append(month)
            continue

        _, coverage = read_captures(root / month, month, [clan_tag])
        payloads = [row["payload"] for row in coverage]
        statuses = [payload["status"] for payload in payloads]

        if (
            statuses
            and all(status == "ok" for status in statuses)
            and all(
                payload.get("history_reaches_month_start")
                for payload in payloads
            )
        ):
            ok.append(month)
        elif statuses and all(
            status in {"http_403", "http_404"} for status in statuses
        ):
            inaccessible.append(month)
        elif any(
            status in {"http_429", "budget_exhausted", "error"}
            or status.startswith("http_5")
            for status in statuses
        ):
            failed.append(month)
        else:
            incomplete.append(month)

    last_ok = max(ok) if ok else None

    if failed:
        return "temporary_failure", last_ok

    if ok and not incomplete and not inaccessible:
        return "recovered", last_ok

    if inaccessible and not ok and not incomplete:
        return "inaccessible", last_ok

    if ok or incomplete:
        return "partial", last_ok

    return "temporary_failure", last_ok
