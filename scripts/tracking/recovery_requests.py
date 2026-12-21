"""Registro persistente de solicitudes de recuperación histórica.

Las restricciones de unicidad no se confían (Databricks las trata como
informativas); el registro es idempotente mediante MERGE INTO con
condición ON t.clan_tag = src.clan_tag y DO NOTHING cuando ya existe.
"""

import os

from scripts.common.config import CATALOG


TABLE = f"{CATALOG}.control.clan_war_recovery_requests"

# Una solicitud por clan y modalidad. Las filas antiguas no tienen la
# columna kind y se consideran de guerras normales.
KINDS = ("warlog", "cwl")
REQUEST_PREFIX = {"warlog": "chw", "cwl": "ccwl"}


def request_kind(kind):
    if kind not in KINDS:
        raise ValueError(f"Modalidad no válida: {kind!r}")
    return kind


def kind_condition(kind, column="kind"):
    return f"coalesce({column}, 'warlog') = '{request_kind(kind)}'"

# Ventana de meses cerrados que recupera una activación. Es solo la
# ventana reciente a rellenar, no el histórico completo de ClanReport.
RECOVERY_LOOKBACK_MONTHS = 3
RECOVERY_LOOKBACK_LIMITS = (1, 24)


def recovery_lookback_months():
    raw = os.getenv(
        "COC_RECOVERY_LOOKBACK_MONTHS",
        str(RECOVERY_LOOKBACK_MONTHS),
    )

    try:
        value = int(raw)
    except ValueError:
        return RECOVERY_LOOKBACK_MONTHS

    low, high = RECOVERY_LOOKBACK_LIMITS
    return value if low <= value <= high else RECOVERY_LOOKBACK_MONTHS


def registration_sql(clan_tag, months_from, months_to=None, max_requests=3000,
                     max_429_retries=2, priority=1, kind="warlog"):
    kind = request_kind(kind)
    request_id = f"{REQUEST_PREFIX[kind]}-{clan_tag[1:].upper()}"

    return f"""
MERGE INTO {TABLE} t
USING (
    SELECT
        '{request_id}' AS request_id,
        '{clan_tag}' AS clan_tag,
        '{kind}' AS kind,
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
ON t.clan_tag = src.clan_tag AND coalesce(t.kind, 'warlog') = src.kind
WHEN MATCHED THEN UPDATE SET t.updated_at = t.updated_at
WHEN NOT MATCHED THEN INSERT (
    request_id, clan_tag, kind, request_status, recovery_status, priority,
    activation_started_at, months_from, months_to, max_requests, max_429_retries,
    attempt_count, created_at, updated_at
) VALUES (
    src.request_id, src.clan_tag, src.kind, src.request_status, src.recovery_status,
    src.priority, src.activation_started_at, src.months_from, src.months_to,
    src.max_requests, src.max_429_retries, src.attempt_count,
    src.created_at, src.updated_at
);
"""


REGISTRATION_RETRIES = 10


def register_request(clan_tag, months_from, months_to=None, max_requests=3000,
                     max_429_retries=2, priority=1, kind="warlog"):
    """Registra la solicitud si aún no existe (idempotente por clan).

    Dos activaciones concurrentes del mismo clan pueden chocar en el
    MERGE de Delta; el perdedor del conflicto reintenta y el segundo
    intento ya no inserta nada.
    """

    sql = registration_sql(
        clan_tag,
        months_from,
        months_to=months_to,
        max_requests=max_requests,
        max_429_retries=max_429_retries,
        priority=priority,
        kind=kind,
    )

    from scripts.common.databricks import execute_sql

    from random import random
    from time import sleep

    for attempt in range(1, REGISTRATION_RETRIES + 1):
        try:
            execute_sql(sql)
            return True
        except RuntimeError as error:
            concurrent = "CONCURRENT" in str(error).upper()
            if not concurrent or attempt == REGISTRATION_RETRIES:
                raise
            sleep(0.3 * attempt + random())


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


def claim_sql(limit, run_id, claim_expires_at, *, charge_attempt=True, kind="warlog"):
    """Reclama hasta limit solicitudes QUEUED en una sola sentencia.

    El UPDATE exterior repite la condición request_status = 'QUEUED',
    de modo que una reclamación concurrente de las mismas filas no las
    duplica (Delta serializa las escrituras; la perdedora debe
    reintentarse).
    """

    attempt = """attempt_count = coalesce(attempt_count, 0) + 1,
        last_attempt_at = current_timestamp(),""" if charge_attempt else ""
    return f"""
    UPDATE {TABLE}
    SET request_status = 'RUNNING',
        recovery_status = 'in_progress',
        run_id = '{run_id}',
        claim_expires_at = '{claim_expires_at}',
        {attempt}
        updated_at = current_timestamp()
    WHERE request_id IN (
        SELECT request_id
        FROM {TABLE}
        WHERE request_status = 'QUEUED'
          AND {kind_condition(kind)}
          AND (not_before_at IS NULL OR not_before_at <= current_timestamp())
         ORDER BY priority, created_at, request_id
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
    ORDER BY priority, created_at, request_id
    """


def claim_requests(limit=1, run_id=None, claim_expires_at=None, *, charge_attempt=True,
                   kind="warlog"):
    """Ejecuta la reclamación y devuelve las filas reclamadas."""

    if not run_id or not claim_expires_at:
        raise ValueError("La reclamación requiere run_id y caducidad")

    from scripts.common.databricks import execute_sql

    execute_sql(claim_sql(limit, run_id, claim_expires_at, charge_attempt=charge_attempt,
                          kind=kind))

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




RECONCILE_DAYS = 7
RECONCILE_LIMIT = 20


def pending_reconciliations_sql(days=RECONCILE_DAYS, limit=RECONCILE_LIMIT):
    """Clanes activados recientemente sin solicitud de recuperación.

    Reconcilia el caso en que la activación se confirmó pero el registro
    de la recuperación falló (o al revés, el clan se activó sin pasar por
    la cola).
    """

    return f"""
    SELECT t.clan_tag
    FROM {CATALOG}.control.clan_tracking t
    WHERE t.tracking_status = 'ACTIVE'
      AND coalesce(t.last_seen_at, t.updated_at)
          >= current_timestamp() - INTERVAL {int(days)} DAYS
      AND NOT EXISTS (
          SELECT 1
          FROM {TABLE} r
          WHERE r.clan_tag = t.clan_tag
            AND {kind_condition("warlog", "r.kind")}
      )
    ORDER BY t.clan_tag
    LIMIT {int(limit)}
    """


def reconcile_requests(days=RECONCILE_DAYS, limit=RECONCILE_LIMIT):
    """Registra solicitudes que falten para activaciones recientes."""

    from scripts.common.databricks import execute_sql

    rows = execute_sql(pending_reconciliations_sql(days, limit))
    tags = [row[0] for row in rows]

    if tags:
        register_requests(tags)

    return len(tags)


def default_month_window(now=None, lookback=None, kind="warlog"):
    """Ventana acotada de meses: (months_from, months_to).

    Guerras normales terminan en el último mes cerrado; CWL incluye el
    mes en curso porque sus guerras finalizadas ya están disponibles.
    """

    from scripts.common.calendar import current_month, previous_month

    if lookback is None:
        lookback = recovery_lookback_months()

    if lookback < 1:
        raise ValueError("Lookback no válido")

    kind = request_kind(kind)
    last = current_month(now) if kind == "cwl" else previous_month(now)
    year, month = map(int, last.split("-"))
    index = year * 12 + month - 1 - (lookback - 1)
    first_year, first_month = divmod(index, 12)

    return f"{first_year:04d}-{first_month + 1:02d}", last


def register_requests(tags, months_from=None, months_to=None, max_requests=3000,
                      max_429_retries=2, priority=1, kind="warlog"):
    """Registra una solicitud por tag (idempotente por clan).

    Sin rango explícito se registra una ventana acotada de meses cerrados
    (RECOVERY_LOOKBACK_MONTHS); nunca se lanza un backfill global.
    """

    if months_from is None:
        months_from, default_to = default_month_window(kind=kind)
        months_to = months_to or default_to

    for tag in dict.fromkeys(tags):
        register_request(
            tag,
            months_from,
            months_to=months_to,
            max_requests=max_requests,
            max_429_retries=max_429_retries,
            priority=priority,
            kind=kind,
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


def reopen_settled_requests_sql(request_ids):
    """Undo a pre-build settlement when the run does not complete.

    The requests were marked before dbt so the status models and the wars
    share the snapshot. If dbt or the Gold export then fails, DONE would
    claim data that was never exported, so they return to the queue with
    their attempts preserved.
    """

    from scripts.orchestration.pipeline_state import literal

    if not request_ids:
        return None

    values = ", ".join(literal(request_id) for request_id in request_ids)

    return f"""
    UPDATE {TABLE}
    SET request_status = CASE
            WHEN coalesce(attempt_count, 0) >= {MAX_REQUEST_ATTEMPTS}
                THEN 'EXPIRED'
            ELSE 'QUEUED'
        END,
        recovery_status = 'temporary_failure',
        run_id = null,
        claim_expires_at = null,
        updated_at = current_timestamp()
    WHERE request_id IN ({values})
      AND request_status = 'DONE'
    """


def reopen_settled_requests(request_ids):
    from scripts.common.databricks import execute_sql

    sql = reopen_settled_requests_sql(request_ids)

    if sql is not None:
        execute_sql(sql)


def reconcile_orphaned_settled_requests_sql(stale_hours=2):
    """Reopen requests settled by a run that never completed the snapshot.

    Covers abrupt runner termination: the process died after settle_recovery
    (requests marked DONE) but before the failure handler could reopen them.
    Only touches runs that are definitively failed/expired, or RUNNING rows
    stale long enough that no active runner can still be finishing the export.
    """

    return f"""
    UPDATE {TABLE}
    SET request_status = CASE
            WHEN coalesce(attempt_count, 0) >= {MAX_REQUEST_ATTEMPTS}
                THEN 'EXPIRED'
            ELSE 'QUEUED'
        END,
        recovery_status = 'temporary_failure',
        run_id = null,
        claim_expires_at = null,
        updated_at = current_timestamp()
    WHERE request_status = 'DONE'
      AND run_id IS NOT NULL
      AND (
        run_id IN (
            SELECT run_id FROM {CATALOG}.control.pipeline_runs
            WHERE status IN ('FAILED', 'EXPIRED')
        )
        OR run_id IN (
            SELECT run_id FROM {CATALOG}.control.pipeline_runs
            WHERE status = 'RUNNING'
              AND updated_at < current_timestamp() - INTERVAL {int(stale_hours)} HOURS
        )
      )
    """


def reconcile_orphaned_settled_requests(stale_hours=2):
    from scripts.common.databricks import execute_sql

    execute_sql(reconcile_orphaned_settled_requests_sql(stale_hours=stale_hours))


def reopen_request_sql(clan_tag, kind="warlog", months_from=None, months_to=None):
    """SQL para reabrir una solicitud DONE/EXPIRED (el clan puede volver
    a pedir recuperación). Conserva last_recovered_month; los meses
    ya recuperados se filtran al reclamar. Permite ampliar la ventana
    de una solicitud ya registrada sin crear otra fila."""

    kind = request_kind(kind)
    window = ""
    if months_from:
        window += f", months_from = '{months_from}'"
    if months_to:
        window += f", months_to = '{months_to}'"

    return f"""
    UPDATE {TABLE}
    SET request_status = 'QUEUED',
        recovery_status = 'pending',
        run_id = null,
        claim_expires_at = null,
        attempt_count = 0,
        {window[2:] if window else "updated_at = current_timestamp()"},
        updated_at = current_timestamp()
    WHERE clan_tag = '{clan_tag}'
      AND {kind_condition(kind)}
      AND request_status IN ('DONE', 'EXPIRED')
    """


def recovery_due(interval_hours=24, kinds=KINDS):
    """True si hay trabajo en cola y la última recuperación no es reciente.

    Reserva como máximo una ejecución de recuperación por intervalo,
    para que la ingesta ordinaria conserve la prioridad. Con varias
    modalidades se considera pendiente cualquiera de ellas, de modo que
    una no quede bloqueada por la otra.
    """

    kinds = tuple(request_kind(kind) for kind in kinds)
    kind_filter = " OR ".join(kind_condition(kind) for kind in kinds)

    from scripts.common.databricks import execute_sql

    queued = execute_sql(f"""
        SELECT count(*)
        FROM {TABLE}
        WHERE request_status = 'QUEUED'
          AND ({kind_filter})
          AND (not_before_at IS NULL OR not_before_at <= current_timestamp())
    """)

    if not queued or int(queued[0][0]) == 0:
        return False
    if not interval_hours:
        return True

    recent = execute_sql(f"""
        SELECT count(*)
        FROM {TABLE}
        WHERE last_attempt_at IS NOT NULL
          AND ({kind_filter})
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
          AND run_id = '{run_id}'
          AND request_status = 'RUNNING'
    """)

    return final_status


def finalize_batch_requests(run_id, outcomes):
    """Settle a batch atomically; replay cannot charge attempts twice."""
    from scripts.common.databricks import execute_sql
    from scripts.orchestration.pipeline_state import literal

    rows = ",\n".join(
        f"({literal(request_id)}, {literal(status)}, "
        f"{literal(month) if month else 'CAST(NULL AS STRING)'}, {int(attempted)})"
        for request_id, status, month, attempted in outcomes
    )
    if not rows:
        return
    execute_sql(f"""
        MERGE INTO {TABLE} t
        USING (SELECT * FROM VALUES {rows}
               AS outcome(request_id, recovery_status, last_month, attempted)) s
        ON t.request_id = s.request_id AND t.run_id = {literal(run_id)}
           AND t.request_status = 'RUNNING'
        WHEN MATCHED THEN UPDATE SET
            t.request_status = CASE
                WHEN s.recovery_status IN ('recovered', 'inaccessible', 'unavailable') THEN 'DONE'
                WHEN s.attempted = 1 AND t.attempt_count + 1 >= {MAX_REQUEST_ATTEMPTS} THEN 'EXPIRED'
                ELSE 'QUEUED'
            END,
            t.recovery_status = s.recovery_status,
            t.attempt_count = t.attempt_count + s.attempted,
            t.last_attempt_at = CASE WHEN s.attempted = 1 THEN current_timestamp() ELSE t.last_attempt_at END,
            t.last_recovered_month = coalesce(s.last_month, t.last_recovered_month),
            t.run_id = CASE
                WHEN s.recovery_status IN ('recovered', 'inaccessible', 'unavailable') THEN t.run_id
                WHEN s.attempted = 1 AND t.attempt_count + 1 >= {MAX_REQUEST_ATTEMPTS} THEN t.run_id
                ELSE NULL
            END,
            t.claim_expires_at = NULL,
            t.updated_at = current_timestamp()
    """)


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

    last_ok = None
    for month in months:
        if month not in ok:
            break
        last_ok = month

    if failed:
        return "temporary_failure", last_ok

    if ok and not incomplete and not inaccessible:
        return "recovered", last_ok

    if inaccessible and not ok and not incomplete:
        return "inaccessible", last_ok

    if ok or incomplete:
        return "partial", last_ok

    return "temporary_failure", last_ok


PUBLIC_COLUMNS = (
    "clan_tag",
    "recovery_status",
    "months_from",
    "months_to",
    "last_recovered_month",
    "updated_at",
)


def public_status_sql(limit=0):
    """Proyección pública: sin run_id, intentos ni mensajes de error."""

    limit_clause = f"LIMIT {int(limit)}" if limit else ""

    return f"""
    SELECT {", ".join(PUBLIC_COLUMNS)}
    FROM {TABLE}
    ORDER BY clan_tag
    {limit_clause}
    """
