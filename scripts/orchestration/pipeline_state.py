"""Persistencia del estado operacional del pipeline."""

import hashlib
import json
import re

from uuid import uuid4

from scripts.common.config import CATALOG
from scripts.common.databricks import execute_sql


RUNS = f"{CATALOG}.control.pipeline_runs"
BATCHES = f"{CATALOG}.control.pipeline_batches"

RUN_STAGES = (
    "STARTED",
    "EXTRACTED",
    "EXPORTED",
    "BRONZE_LOADED",
    "DBT_BUILT",
    "COMPLETED",
)

MAX_RUN_ATTEMPTS = 3

BATCH_STAGES = (
    "CLOSED",
    "UPLOADED",
    "BRONZE_LOADED",
    "DBT_BUILT",
)

PIPELINES = {
    "warlog": ("normales", "normal_wars_daily"),
    "currentwar": ("normal_details", "normal_wars_daily"),
    "cwl": ("cwl", "cwl_monthly"),
}

RUN_COLUMNS = (
    "run_id",
    "pipeline",
    "stage",
    "status",
    "capture_root",
    "seasons",
    "clans_queried",
    "dbt_scope",
    "dbt_run_id",
    "dbt_attempt",
    "error_stage",
    "error_message",
    "started_at",
    "finished_at",
    "updated_at",
    "run_attempts",
    "deadline_at",
)

BATCH_COLUMNS = (
    "season",
    "batch",
    "run_id",
    "kind",
    "stage",
    "manifest_sha256",
    "bronze_run_id",
    "bronze_attempt",
    "created_at",
    "uploaded_at",
    "bronze_loaded_at",
    "dbt_built_at",
    "updated_at",
)


def literal(value):
    """Construye un literal SQL seguro."""

    if value is None:
        return "null"

    if isinstance(value, bool):
        return str(value).lower()

    if isinstance(value, int):
        return str(value)

    encoded = str(value).encode("utf-8").hex()

    return f"decode(unhex('{encoded}'), 'UTF-8')"


def as_dicts(columns, rows):
    return [
        dict(zip(columns, row))
        for row in rows
    ]


def validate_season(season):
    if not re.fullmatch(
        r"\d{4}-(0[1-9]|1[0-2])",
        season,
    ):
        raise ValueError(f"Temporada no válida: {season}")


def validate_batch(batch):
    if not re.fullmatch(r"lote_\d+", batch):
        raise ValueError(f"Lote no válido: {batch}")


def validate_transition(current, target, stages):
    if current not in stages or target not in stages:
        raise ValueError("Etapa no válida")

    if current == target:
        return

    if stages.index(target) != stages.index(current) + 1:
        raise ValueError(
            f"Transición no permitida: {current} -> {target}"
        )


def affected_rows(result):
    if not result or not result[0]:
        raise RuntimeError(
            "Databricks no devolvió filas afectadas"
        )

    return int(result[0][0])


def require_one(result):
    if affected_rows(result) != 1:
        raise RuntimeError(
            f"La operación debía modificar exactamente una fila. Respuesta SQL: {result!r}"
        )


def get_run(run_id):
    rows = execute_sql(f"""
        select {", ".join(RUN_COLUMNS)}
        from {RUNS}
        where run_id = {literal(run_id)}
    """)

    if len(rows) != 1:
        raise ValueError(
            f"Ciclo inexistente o duplicado: {run_id}"
        )

    run = as_dicts(RUN_COLUMNS, rows)[0]

    if isinstance(run["seasons"], str):
        run["seasons"] = json.loads(run["seasons"])

    if run["run_attempts"] is not None:
        run["run_attempts"] = int(run["run_attempts"])

    return run


def pending_runs():
    rows = execute_sql(f"""
        select {", ".join(RUN_COLUMNS)}
        from {RUNS}
        where status not in ('SUCCESS', 'EXPIRED')
        order by started_at
    """)

    return as_dicts(RUN_COLUMNS, rows)


def create_run(
    pipeline,
    capture_root,
    seasons,
    run_id=None,
    deadline_at=None,
):
    if pipeline not in PIPELINES:
        raise ValueError("Pipeline no válido")

    seasons = sorted(set(seasons))

    if not seasons:
        raise ValueError("Debe existir alguna temporada")

    for season in seasons:
        validate_season(season)

    if pending_runs():
        raise RuntimeError(
            "Existe un ciclo pendiente de recuperación"
        )

    run_id = run_id or str(uuid4())

    _, scope = PIPELINES[pipeline]

    seasons_sql = ", ".join(
        literal(month)
        for month in seasons
    )

    require_one(execute_sql(f"""
        insert into {RUNS} (
            run_id,
            pipeline,
            stage,
            status,
            capture_root,
            seasons,
            dbt_scope,
            dbt_attempt,
            started_at,
            updated_at,
            run_attempts,
            deadline_at
        )
        select
            {literal(run_id)},
            {literal(pipeline)},
            'STARTED',
            'RUNNING',
            {literal(capture_root)},
            array({seasons_sql}),
            {literal(scope)},
            0,
            current_timestamp(),
            current_timestamp(),
            0,
            {literal(deadline_at)}
    """))

    return run_id


def confirm_transition(result, read_state, expected):
    """Confirmar una transición mediante el estado persistido."""

    try:
        count = affected_rows(result)
    except (RuntimeError, ValueError, TypeError):
        count = None

    if count == 1:
        return

    if count is not None and count > 1:
        raise RuntimeError(
            f"Transición afectó a {count} filas"
        )

    record = read_state()

    if record is not None and all(
        record.get(key) == value
        for key, value in expected.items()
    ):
        print(
            "Transición confirmada mediante estado persistido.",
            flush=True,
        )
        return

    raise RuntimeError(
        f"No se pudo confirmar la transición. "
        f"Respuesta SQL: {result!r}. "
        f"Estado esperado: {expected!r}"
    )


def advance_run(run_id, target, clans_queried=None):
    run = get_run(run_id)

    if run["status"] != "RUNNING":
        raise RuntimeError("El ciclo no está activo")

    current = run["stage"]

    validate_transition(
        current,
        target,
        RUN_STAGES,
    )

    if current == target:
        return

    assignments = [
        f"stage = {literal(target)}",
        "updated_at = current_timestamp()",
    ]

    if clans_queried is not None:
        if clans_queried < 0:
            raise ValueError("Número de clanes no válido")

        assignments.append(
            f"clans_queried = {int(clans_queried)}"
        )

    if target == "COMPLETED":
        assignments.extend([
            "status = 'SUCCESS'",
            "finished_at = current_timestamp()",
        ])

    result = execute_sql(f"""
        update {RUNS}
        set {", ".join(assignments)}
        where run_id = {literal(run_id)}
            and stage = {literal(current)}
            and status = 'RUNNING'
    """)


    expected = {
        "stage": target,
        "status": (
            "SUCCESS" if target == "COMPLETED"
            else "RUNNING"
        ),
    }

    if clans_queried is not None:
        expected["clans_queried"] = clans_queried

    confirm_transition(
        result,
        lambda: get_run(run_id),
        expected,
    )


def fail_run(run_id, error_stage, error_message):
    require_one(execute_sql(f"""
        update {RUNS}
        set
            status = 'FAILED',
            error_stage = {literal(error_stage)},
            error_message = {literal(str(error_message)[:4000])},
            updated_at = current_timestamp()
        where run_id = {literal(run_id)}
            and status <> 'SUCCESS'
    """))


def resume_run(run_id):
    run = get_run(run_id)

    if run["status"] == "SUCCESS":
        raise ValueError("El ciclo ya está completado")

    require_one(execute_sql(f"""
        update {RUNS}
        set
            status = 'RUNNING',
            error_stage = null,
            error_message = null,
            updated_at = current_timestamp()
        where run_id = {literal(run_id)}
            and status <> 'SUCCESS'
    """))

    return get_run(run_id)


def attempt_run(run_id):
    """Reanuda una ejecución fallida, contando los intentos.

    Devuelve el run actualizado, o None cuando se alcanzó
    MAX_RUN_ATTEMPTS.
    """

    run = get_run(run_id)

    if run["status"] != "FAILED":
        return run

    if (run.get("run_attempts") or 0) >= MAX_RUN_ATTEMPTS:
        return None

    result = execute_sql(f"""
        update {RUNS}
        set
            status = 'RUNNING',
            run_attempts = coalesce(run_attempts, 0) + 1,
            error_stage = null,
            error_message = null,
            updated_at = current_timestamp()
        where run_id = {literal(run_id)}
            and status = 'FAILED'
    """)

    confirm_transition(
        result,
        lambda: get_run(run_id),
        {"status": "RUNNING", "run_attempts": (run.get("run_attempts") or 0) + 1},
    )

    return get_run(run_id)


def expire_run(run_id, error_stage, error_message):
    """Marca un ciclo como terminal EXPIRED sin tocar su etapa."""

    run = get_run(run_id)

    if run["status"] == "EXPIRED":
        return run

    require_one(execute_sql(f"""
        update {RUNS}
        set
            status = 'EXPIRED',
            error_stage = {literal(error_stage)},
            error_message = {literal(str(error_message)[:4000])},
            finished_at = current_timestamp(),
            updated_at = current_timestamp()
        where run_id = {literal(run_id)}
            and status not in ('SUCCESS', 'EXPIRED')
    """))

    return get_run(run_id)


def get_batches(run_id):
    rows = execute_sql(f"""
        select {", ".join(BATCH_COLUMNS)}
        from {BATCHES}
        where run_id = {literal(run_id)}
        order by season, batch
    """)

    return as_dicts(BATCH_COLUMNS, rows)


def get_batch(season, batch):
    rows = execute_sql(f"""
        select {", ".join(BATCH_COLUMNS)}
        from {BATCHES}
        where season = {literal(season)}
            and batch = {literal(batch)}
    """)

    if len(rows) > 1:
        raise RuntimeError("Lote operacional duplicado")

    if not rows:
        return None

    return as_dicts(BATCH_COLUMNS, rows)[0]


def register_batch(run_id, folder):
    from pathlib import Path

    from scripts.batches.ingestar_lote import inventory

    folder = Path(folder)

    manifest_path = folder / "manifest_ingesta.json"
    raw = manifest_path.read_bytes()
    manifest = json.loads(raw)

    season = manifest["season"]
    batch = manifest["batch"]
    kind = manifest["kind"]

    validate_season(season)
    validate_batch(batch)

    expected = inventory(
        folder,
        season,
        batch,
        kind,
    )

    if expected != manifest:
        raise ValueError("El lote no coincide con su manifiesto")

    digest = hashlib.sha256(raw).hexdigest()

    run = get_run(run_id)

    if run["status"] != "RUNNING":
        raise RuntimeError("El ciclo no está activo")

    if season not in run["seasons"]:
        raise ValueError("Temporada ajena al ciclo")

    expected_kind, _ = PIPELINES[run["pipeline"]]

    if kind != expected_kind:
        raise ValueError("Tipo de lote incompatible")

    previous = get_batch(season, batch)

    if previous:
        if (
            previous["run_id"] != run_id
            or previous["manifest_sha256"] != digest
        ):
            raise RuntimeError(
                "El lote ya pertenece a otro ciclo "
                "o su manifiesto ha cambiado"
            )

        return previous

    if run["stage"] not in {"STARTED", "EXTRACTED"}:
        raise RuntimeError(
            "No se admiten nuevos lotes "
            "después de cerrar la exportación"
        )

    execute_sql(f"""
        merge into {BATCHES} as target
        using (
            select
                {literal(season)} as season,
                {literal(batch)} as batch,
                {literal(run_id)} as run_id,
                {literal(kind)} as kind,
                {literal(digest)} as manifest_sha256
        ) as source
        on target.season = source.season
            and target.batch = source.batch

        when not matched then insert (
            season,
            batch,
            run_id,
            kind,
            stage,
            manifest_sha256,
            bronze_attempt,
            created_at,
            updated_at
        )
        values (
            source.season,
            source.batch,
            source.run_id,
            source.kind,
            'CLOSED',
            source.manifest_sha256,
            0,
            current_timestamp(),
            current_timestamp()
        )
    """)

    registered = get_batch(season, batch)

    if (
        registered is None
        or registered["run_id"] != run_id
        or registered["manifest_sha256"] != digest
    ):
        raise RuntimeError("Registro de lote incoherente")

    return registered


def advance_batch(season, batch, target):
    record = get_batch(season, batch)

    if record is None:
        raise ValueError("Lote no registrado")

    current = record["stage"]

    validate_transition(
        current,
        target,
        BATCH_STAGES,
    )

    if current == target:
        return

    timestamp_column = {
        "UPLOADED": "uploaded_at",
        "BRONZE_LOADED": "bronze_loaded_at",
        "DBT_BUILT": "dbt_built_at",
    }[target]

    result = execute_sql(f"""
        update {BATCHES}
        set
            stage = {literal(target)},
            {timestamp_column} = current_timestamp(),
            updated_at = current_timestamp()
        where season = {literal(season)}
            and batch = {literal(batch)}
            and stage = {literal(current)}
    """)


    confirm_transition(
        result,
        lambda: get_batch(season, batch),
        {"stage": target},
    )


def job_token(*parts):
    payload = json.dumps(
        [CATALOG, *parts],
        separators=(",", ":"),
        ensure_ascii=True,
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


def prepare_bronze_attempt(season, batch):
    record = get_batch(season, batch)

    if record is None:
        raise ValueError("Lote no registrado")

    if record["stage"] != "UPLOADED":
        raise RuntimeError(
            "El lote debe estar en UPLOADED"
        )

    attempt = int(record["bronze_attempt"])

    if attempt == 0:
        require_one(execute_sql(f"""
            update {BATCHES}
            set
                bronze_attempt = 1,
                updated_at = current_timestamp()
            where season = {literal(season)}
                and batch = {literal(batch)}
                and stage = 'UPLOADED'
                and bronze_attempt = 0
        """))

        attempt = 1

    return attempt


def save_bronze_run_id(season, batch, attempt, run_id):
    require_one(execute_sql(f"""
        update {BATCHES}
        set
            bronze_run_id = {int(run_id)},
            updated_at = current_timestamp()
        where season = {literal(season)}
            and batch = {literal(batch)}
            and stage = 'UPLOADED'
            and bronze_attempt = {int(attempt)}
            and (
                bronze_run_id is null
                or bronze_run_id = {int(run_id)}
            )
    """))


def prepare_dbt_attempt(run_id):
    record = get_run(run_id)

    if record["stage"] != "BRONZE_LOADED":
        raise RuntimeError(
            "Bronze todavía no está completado"
        )

    if record["status"] != "RUNNING":
        raise RuntimeError("Ciclo no activo")

    attempt = int(record["dbt_attempt"])

    if attempt == 0:
        require_one(execute_sql(f"""
            update {RUNS}
            set
                dbt_attempt = 1,
                updated_at = current_timestamp()
            where run_id = {literal(run_id)}
                and stage = 'BRONZE_LOADED'
                and status = 'RUNNING'
                and dbt_attempt = 0
        """))

        attempt = 1

    return attempt


def save_dbt_run_id(run_id, attempt, dbt_run_id):
    require_one(execute_sql(f"""
        update {RUNS}
        set
            dbt_run_id = {int(dbt_run_id)},
            updated_at = current_timestamp()
        where run_id = {literal(run_id)}
            and stage = 'BRONZE_LOADED'
            and status = 'RUNNING'
            and dbt_attempt = {int(attempt)}
            and (
                dbt_run_id is null
                or dbt_run_id = {int(dbt_run_id)}
            )
    """))


def retry_bronze_attempt(season, batch):
    from scripts.common.config import MAX_JOB_ATTEMPTS

    from scripts.common.databricks import (
        get_job_run,
        job_outcome,
    )

    record = get_batch(season, batch)

    if record is None:
        raise ValueError("Lote no registrado")

    if record["stage"] != "UPLOADED":
        raise RuntimeError(
            "El lote no admite reintentos de Bronze"
        )

    attempt = int(record["bronze_attempt"])
    run_id = record["bronze_run_id"]

    if run_id is None:
        raise RuntimeError(
            "No se conoce el resultado del intento anterior"
        )

    if attempt >= MAX_JOB_ATTEMPTS:
        raise RuntimeError(
            "Límite de intentos de Bronze alcanzado"
        )

    if job_outcome(get_job_run(run_id)) != "FAILED":
        raise RuntimeError(
            "El intento anterior no ha fallado definitivamente"
        )

    require_one(execute_sql(f"""
        update {BATCHES}
        set
            bronze_attempt = bronze_attempt + 1,
            bronze_run_id = null,
            updated_at = current_timestamp()
        where season = {literal(season)}
            and batch = {literal(batch)}
            and stage = 'UPLOADED'
            and bronze_attempt = {attempt}
            and bronze_run_id = {int(run_id)}
    """))

    return attempt + 1


def retry_dbt_attempt(run_id):
    from scripts.common.config import MAX_JOB_ATTEMPTS

    from scripts.common.databricks import (
        get_job_run,
        job_outcome,
    )

    record = get_run(run_id)

    if record["stage"] != "BRONZE_LOADED":
        raise RuntimeError(
            "El ciclo no admite reintentos de dbt"
        )

    if record["status"] != "RUNNING":
        raise RuntimeError(
            "El ciclo debe reanudarse primero"
        )

    attempt = int(record["dbt_attempt"])
    dbt_run_id = record["dbt_run_id"]

    if dbt_run_id is None:
        raise RuntimeError(
            "No se conoce el resultado del intento anterior"
        )

    if attempt >= MAX_JOB_ATTEMPTS:
        raise RuntimeError(
            "Límite de intentos de dbt alcanzado"
        )

    if job_outcome(get_job_run(dbt_run_id)) != "FAILED":
        raise RuntimeError(
            "El intento anterior no ha fallado definitivamente"
        )

    require_one(execute_sql(f"""
        update {RUNS}
        set
            dbt_attempt = dbt_attempt + 1,
            dbt_run_id = null,
            updated_at = current_timestamp()
        where run_id = {literal(run_id)}
            and stage = 'BRONZE_LOADED'
            and status = 'RUNNING'
            and dbt_attempt = {attempt}
            and dbt_run_id = {int(dbt_run_id)}
    """))

    return attempt + 1


def extend_run_seasons(run_id, seasons):
    run = get_run(run_id)

    if run["stage"] != "STARTED":
        raise RuntimeError(
            "Solo se pueden ampliar temporadas durante la extracción"
        )

    if run["status"] != "RUNNING":
        raise RuntimeError("Ciclo no activo")

    seasons = sorted(
        set(run["seasons"]) | set(seasons)
    )

    for season in seasons:
        validate_season(season)

    values = ", ".join(
        literal(season)
        for season in seasons
    )

    require_one(execute_sql(f"""
        update {RUNS}
        set
            seasons = array({values}),
            updated_at = current_timestamp()
        where run_id = {literal(run_id)}
            and stage = 'STARTED'
            and status = 'RUNNING'
    """))

    return seasons
