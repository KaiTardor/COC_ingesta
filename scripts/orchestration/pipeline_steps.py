"""Interfaz de ejecución por etapas del pipeline."""

import argparse
import json
import sys
import traceback

from contextlib import redirect_stdout
from pathlib import Path

from scripts.common.config import LOCK_ROOT
from scripts.common.files import lock_root

from scripts.batches.ingestar_lote import (
    single_runner,
    upload_batch,
)

from scripts.orchestration.pipeline import (
    FLOWS,
    start_tracking_flow,
    start_cwl_flow,
)

from scripts.orchestration.pipeline_state import (
    get_run,
    get_batches,
    pending_runs,
    advance_run,
    advance_batch,
    attempt_run,
    fail_run,
    expire_run,
)

from scripts.orchestration.run_context import (
    load_context,
)

from scripts.orchestration.recuperar_pipeline import (
    validate_local_batch,
    recover_batch,
)

from scripts.orchestration.pipeline_jobs import (
    execute_dbt,
)

from scripts.orchestration.normal_wars_daily import sync_tracking
from scripts.orchestration.warlog_historical import (
    finalize_recovery_batch,
    reopen_recovery,
    settle_recovery,
    prepare_historical,
    prepare_recovery,
)


from scripts.common.remote_snapshots import (
    enabled as remote_enabled,
    persist_capture,
    restore_capture,
    restore_batches,
)

from scripts.common.remote_export_index import (
    enabled as remote_index_enabled,
)


STAGES = [
    "STARTED",
    "EXTRACTED",
    "EXPORTED",
    "BRONZE_LOADED",
    "DBT_BUILT",
    "COMPLETED",
]

REQUIREMENTS = {
    "extract": ("STARTED", "EXTRACTED"),
    "export": ("EXTRACTED", "EXPORTED"),
    "upload": ("EXPORTED", None),
    "bronze": ("EXPORTED", "BRONZE_LOADED"),
    "dbt": ("BRONZE_LOADED", "DBT_BUILT"),
    "finalize": ("DBT_BUILT", "COMPLETED"),
}


def is_recovery(context):
    return (
        "recovery_requests" in context
        or bool(context.get("cwl_recovery_requests"))
    )


def result(run_id, action, skipped=False):
    run = get_run(run_id)
    batches = get_batches(run_id)

    return {
        "action": action,
        "run_id": run_id,
        "flow": run["pipeline"],
        "stage": run["stage"],
        "status": run["status"],
        "has_work": run["status"] != "SUCCESS",
        "skipped": skipped,
        "seasons": run["seasons"],
        "clans_queried": run["clans_queried"],
        "has_batches": bool(batches),
        "batch_count": len(batches),
        "batches": [
            {
                "season": batch["season"],
                "batch": batch["batch"],
                "stage": batch["stage"],
            }
            for batch in batches
        ],
    }


def run_expired(run):
    """True solo si el ciclo venció la fecha límite y aún está en
    STARTED/EXTRACTED, donde las capturas parciales se conservan."""

    deadline = run.get("deadline_at")

    if deadline is None:
        return False

    from scripts.common.calendar import utc_now

    if utc_now().isoformat() < deadline:
        return False

    return run.get("stage") in {"STARTED", "EXTRACTED"}


def prepare(args):
    if args.mode == "historical":
        return prepare_historical(args, result)

    if args.mode == "recovery":
        if args.flow == "cwl":
            from scripts.orchestration.cwl_recovery import prepare_recovery as prepare_cwl_recovery

            return prepare_cwl_recovery(args, result)
        return prepare_recovery(args, result)

    runs = pending_runs()

    if len(runs) > 1:
        raise RuntimeError(
            "Existe más de un ciclo pendiente"
        )

    if runs:
        run = runs[0]

        from scripts.common.calendar import utc_now

        if run.get("pipeline") in {"warlog", "cwl"}:
            context = load_context(run["run_id"])
            if is_recovery(context) and (
                run["stage"] not in {"STARTED", "EXTRACTED"} or context["reserved_batches"]
            ):
                return result(run["run_id"], "prepare")
        else:
            context = {}
        deadline = run.get("deadline_at")

        if deadline is not None and utc_now().isoformat() >= deadline:
            if run.get("stage") not in {"STARTED", "EXTRACTED"}:
                raise RuntimeError(
                    "El ciclo ha superado su fecha límite y tiene trabajo "
                    "irreversible. Repara con: python -m "
                    f"scripts.orchestration.recuperar_pipeline --run-id {run['run_id']} --execute. "
                    "Si sigue fallando: --expire-run-id con --reason."
                )

            expire_run(
                run["run_id"],
                "DEADLINE",
                "La fecha límite del ciclo se ha excedido",
            )
            if is_recovery(context):
                finalize_recovery_batch(context, interrupted=True)
            runs = pending_runs()

            if not runs:
                pass
            elif len(runs) > 1:
                raise RuntimeError(
                    "Existe más de un ciclo pendiente"
                )
            else:
                return result(
                    runs[0]["run_id"],
                    "prepare",
                )

    if runs:
        run = runs[0]

        # Una recuperación histórica incompleta nunca bloquea la ingesta
        # ordinaria: si aún está en una etapa descartable, se libera el
        # hueco y la solicitud vuelve a la cola.
        if run.get("pipeline") == "warlog" and run.get("stage") in {"STARTED", "EXTRACTED"}:
            if context.get("historical"):
                print(
                    "Ciclo de recuperación pendiente liberado para "
                    "priorizar ingesta ordinaria:",
                    run["run_id"],
                )

                expire_run(
                    run["run_id"],
                    "PREEMPTED",
                    "Recuperación aplazada para priorizar ingesta ordinaria",
                )

                try:
                    from scripts.tracking.recovery_requests import finalize_run_request

                    if is_recovery(context):
                        if not reopen_recovery(context):
                            finalize_recovery_batch(context, interrupted=True)
                    else:
                        finalize_run_request(run["run_id"], "temporary_failure")
                except Exception as error:
                    print("Aviso: no se pudo liberar la solicitud:", error)

                runs = pending_runs()

                if len(runs) > 1:
                    raise RuntimeError(
                        "Existe más de un ciclo pendiente"
                    )

    if runs:
        return result(
            runs[0]["run_id"],
            "prepare",
        )

    if args.flow == "cwl":
        run_id = start_cwl_flow(args)

    else:
        run_id = start_tracking_flow(
            args.flow,
            args.max_clans,
            True,
        )

    if run_id is None:
        return {
            "action": "prepare",
            "flow": args.flow,
            "run_id": None,
            "has_work": False,
            "status": "NO_WORK",
        }

    return result(run_id, "prepare")


def checked_context(run):
    context = load_context(run["run_id"])

    if run["pipeline"] == "currentwar":
        if run["stage"] == "STARTED":
            context["seasons"] = sorted(
                set(context["seasons"])
                | set(run["seasons"])
            )

    if (
        context["pipeline"] != run["pipeline"]
        or context["seasons"] != run["seasons"]
        or context["capture_root"] != run["capture_root"]
    ):
        raise RuntimeError(
            "Contexto local y estado operacional incoherentes"
        )

    return context


def extract(run, context):
    flow = run["pipeline"]
    module = FLOWS[flow]

    if remote_enabled():

        if restore_capture(context):
            count = len(context.get("recovery_attempted", context["clans"]))

        else:

            if flow == "cwl" and not context.get("cwl_recovery_requests"):

                from scripts.common.remote_cwl import (
                    restore_baseline,
                )

                restore_baseline(context)

            count = module.extract_cycle(context)

            persist_capture(context)

    else:
        count = module.extract_cycle(context)

    if flow == "currentwar":
        module.reconcile_seasons(context)

    if flow == "cwl":

        advance_run(
            run["run_id"],
            "EXTRACTED",
        )

    else:

        advance_run(
            run["run_id"],
            "EXTRACTED",
            clans_queried=count,
        )


def export(run, context):

    if remote_enabled():
        restore_capture(
            context,
            required=True,
        )

        restore_batches(context)

    if run["pipeline"] == "cwl" and context.get("cwl_recovery_requests"):
        from scripts.orchestration import cwl_recovery

        cwl_recovery.export_cycle(context)
    else:
        FLOWS[run["pipeline"]].export_cycle(context)

    advance_run(
        run["run_id"],
        "EXPORTED",
    )


def upload(run):
    for batch in get_batches(run["run_id"]):

        if batch["stage"] != "CLOSED":
            continue

        with single_runner():

            folder, manifest = validate_local_batch(
                batch
            )

            upload_batch(
                folder,
                manifest,
            )

            advance_batch(
                batch["season"],
                batch["batch"],
                "UPLOADED",
            )


def bronze(run, retry_failed=False):
    run_id = run["run_id"]
    batches = get_batches(run_id)

    if any(
        batch["stage"] == "CLOSED"
        for batch in batches
    ):
        raise RuntimeError(
            "Existen lotes pendientes de subir a Landing"
        )

    for batch in batches:
        recover_batch(
            batch,
            retry_failed=retry_failed,
        )

    batches = get_batches(run_id)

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

    advance_run(
        run_id,
        "BRONZE_LOADED",
    )


def dbt(run, retry_failed=False):
    run_id = run["run_id"]
    batches = get_batches(run_id)

    if batches:
        execute_dbt(
            run_id,
            retry_failed=retry_failed,
        )

        for batch in batches:
            advance_batch(
                batch["season"],
                batch["batch"],
                "DBT_BUILT",
            )

    else:
        print("Sin lotes. Se omite dbt.")

    advance_run(
        run_id,
        "DBT_BUILT",
    )


def finalize(run, context):
    run_id = run["run_id"]
    flow = run["pipeline"]

    if flow in {"warlog", "currentwar"}:

        FLOWS[flow].update_tracking(context)

    if not context.get("historical") and get_batches(run_id):
        sync_tracking()

    if (
        remote_enabled()
        and flow == "cwl"
        and not context.get("cwl_recovery_requests")
    ):

        from scripts.common.remote_cwl import (
            confirm_season,
        )

        confirm_season(context)

    if (
        flow == "warlog" and "recovery_requests" in context
    ) or (
        flow == "cwl" and context.get("cwl_recovery_requests")
    ):
        finalize_recovery_batch(context)

    advance_run(
        run_id,
        "COMPLETED",
    )

    # Solo tras completar el run se da por resuelta la solicitud de
    # recuperación; un fallo aquí no invalida los datos ya procesados
    # (la solicitud se libera al caducar su claim).
    if (
        flow == "warlog"
        and context.get("historical")
        and context.get("clans")
        and context.get("capture_root")
        and "recovery_requests" not in context
    ):
        try:
            from scripts.orchestration.run_context import resolve_data_path
            from scripts.tracking.recovery_requests import (
                classify_captures,
                finalize_run_request,
            )

            recovery_status, last_month = classify_captures(
                resolve_data_path(context["capture_root"]),
                context["seasons"],
                context["clans"][0],
            )

            finalize_run_request(
                run_id,
                recovery_status,
                last_month,
            )

        except Exception as error:
            print(
                "Aviso: no se pudo finalizar la solicitud de recuperación:",
                error,
            )


def process_step(args):
    run_id = args.run_id
    action = args.step

    run = get_run(run_id)

    if run["status"] == "SUCCESS":
        return result(
            run_id,
            action,
            skipped=True,
        )

    pending = pending_runs()

    if (
        len(pending) != 1
        or pending[0]["run_id"] != run_id
    ):
        raise RuntimeError(
            "El ciclo no es el ciclo operacional activo"
        )

    required, target = REQUIREMENTS[action]

    current_index = STAGES.index(run["stage"])
    required_index = STAGES.index(required)

    if current_index > required_index:
        return result(
            run_id,
            action,
            skipped=True,
        )

    if current_index < required_index:
        raise RuntimeError(
            f"{action} requiere {required}; "
            f"estado actual: {run['stage']}"
        )

    context = checked_context(run)
    batch_recovery = is_recovery(context)
    durable_export = run["stage"] not in {"STARTED", "EXTRACTED"} or bool(context.get("reserved_batches"))

    from scripts.common.calendar import utc_now

    if (
        run.get("deadline_at") is not None
        and utc_now().isoformat() >= run["deadline_at"]
        and not (batch_recovery and durable_export)
    ):
        if run.get("stage") not in {"STARTED", "EXTRACTED"}:
            raise RuntimeError(
                "El ciclo ha superado su fecha límite y tiene trabajo "
                "irreversible. Repara con: python -m "
                f"scripts.orchestration.recuperar_pipeline --run-id {run_id} --execute. "
                "Si sigue fallando: --expire-run-id con --reason."
            )

        expire_run(
            run_id,
            "DEADLINE",
            "La fecha límite del ciclo se ha excedido",
        )
        if is_recovery(context):
            if not reopen_recovery(context):
                finalize_recovery_batch(context, interrupted=True)
        raise RuntimeError(
            "El ciclo ha expirado"
        )

    if run["status"] == "FAILED":
        resumed = attempt_run(run_id)

        if resumed is None:
            if batch_recovery and durable_export:
                raise RuntimeError("La recuperación alcanzó el límite de reintentos; conserva sus lotes para reparación.")
            expire_run(
                run_id,
                "ATTEMPTS",
                "El ciclo alcanzó su máximo de intentos",
            )
            if is_recovery(context):
                if not reopen_recovery(context):
                    finalize_recovery_batch(context, interrupted=True)
            raise RuntimeError(
                "El ciclo alcanzó su máximo de intentos"
            )

    try:

        if remote_enabled():

            if action in {"upload", "bronze"}:
                restore_batches(
                    context,
                    required=True,
                )

            elif action == "finalize":
                restore_capture(
                    context,
                    required=True,
                )

        if action == "extract":
            extract(run, context)

        elif action == "export":
            export(run, context)

        elif action == "upload":
            upload(run)

        elif action == "bronze":
            bronze(
                run,
                retry_failed=args.retry_failed,
            )

        elif action == "dbt":
            # Bronze ya confirmó la carga: fija los estados antes de que dbt
            # construya los modelos Gold que exporta el mismo snapshot.
            settle_recovery(context)
            dbt(
                run,
                retry_failed=args.retry_failed,
            )

        elif action == "finalize":
            finalize(run, context)

    except Exception as error:

        # dbt o la exportación Gold no terminaron: el asentamiento previo
        # no puede dejar solicitudes cerradas sin snapshot.
        try:
            reopen_recovery(context)
        except Exception:
            traceback.print_exc()

        try:
            fail_run(
                run_id,
                action.upper(),
                str(error),
            )
        except Exception:
            traceback.print_exc()

        raise

    return result(run_id, action)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--step",
        required=True,
        choices=[
            "prepare",
            *REQUIREMENTS,
        ],
    )

    parser.add_argument(
        "--flow",
        choices=FLOWS,
    )

    parser.add_argument("--run-id")

    parser.add_argument(
        "--max-clans",
        type=int,
        default=5,
    )

    parser.add_argument("--month")
    parser.add_argument("--historical-month")
    parser.add_argument("--historical-end-month")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--root", type=Path)
    parser.add_argument("--previous", type=Path)

    parser.add_argument(
        "--mode",
        choices=["track", "discover", "extract", "historical", "recovery"],
        default="track",
    )

    parser.add_argument(
        "--recovery-interval-hours",
        type=int,
        default=0,
        help="Mínimo de horas entre recuperaciones (0 = cada ciclo)",
    )

    parser.add_argument(
        "--max-requests",
        type=int,
        default=3000,
    )
    parser.add_argument(
        "--max-429-retries",
        type=int,
        default=2,
    )

    parser.add_argument(
        "--max-per-division",
        type=int,
        default=24,
    )

    parser.add_argument(
        "--retry-failed",
        action="store_true",
    )

    args = parser.parse_args()
    args.execute = True

    if remote_enabled() != remote_index_enabled():
        parser.error(
            "El almacenamiento y el índice remoto "
            "deben habilitarse conjuntamente"
        )

    if args.step == "prepare":
        if not args.flow:
            parser.error("prepare requiere --flow")
        if args.mode == "historical":
            if args.flow != "warlog" or not args.historical_month:
                parser.error("El histórico requiere --flow warlog y --historical-month")
        elif args.mode == "recovery":
            if args.flow not in {"warlog", "cwl"}:
                parser.error("La recuperación requiere --flow warlog o cwl")
        elif args.historical_month or args.historical_end_month or args.dry_run:
            parser.error("La consulta histórica requiere --mode historical")

    elif not args.run_id:
        parser.error("La etapa requiere --run-id")

    if (
        args.max_clans < 0
        or args.max_requests < 1
        or args.max_per_division < 1
        or args.max_429_retries < 0
        or args.recovery_interval_hours < 0
    ):
        parser.error("Límites no válidos")

    try:
        # Mantener stdout reservado para el JSON.
        with redirect_stdout(sys.stderr):

            with lock_root(LOCK_ROOT / "pipeline"):

                if args.step == "prepare":
                    output = prepare(args)

                else:
                    output = process_step(args)

        print(
            json.dumps(
                output,
                ensure_ascii=False,
            ),
            flush=True,
        )

    except Exception as error:
        traceback.print_exc()

        parser.exit(
            1,
            f"Etapa detenida: {error}\n",
        )


if __name__ == "__main__":
    main()
