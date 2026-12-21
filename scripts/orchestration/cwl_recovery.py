"""Recuperación histórica de CWL reutilizando la cola y el pipeline CWL.

Un run procesa todas las temporadas pedidas por las solicitudes
reclamadas: cada grupo de ClashKing se consulta una sola vez, la captura
usa el contrato existente y se reutilizan Bronze/Silver/Gold/export. Las
solicitudes CWL viven en la cola compartida con su propio ``kind``.
"""

from datetime import datetime, timedelta

from scripts.common.calendar import utc_now
from scripts.common.api import RequestUsage, request_budget
from urllib.parse import quote

from scripts.extraction import clashk_cwl
from scripts.orchestration.run_context import resolve_data_path, save_context

DEADLINE_MINUTES = 45
CLAIM_HOURS = 1


def requests(context):
    return context.get("cwl_recovery_requests") or []


def _deadline(context):
    return datetime.fromisoformat(context["created_at"]) + timedelta(minutes=DEADLINE_MINUTES)


def _season_root(context, season):
    return resolve_data_path(context["capture_root"]) / season


def _war_path(root, entry, war_tag):
    import json

    manifest_path = root / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else {}
    record = (manifest.get("groups") or {}).get(entry["group_id"]) or {}
    league = record.get("league_id")
    folder = record.get("group_folder")
    if league and folder:
        base = root / str(league) / folder
    else:
        base = root / (record.get("division_slug") or "_unclassified") / entry["group_id"]
    return base / "guerras" / (war_tag.lstrip("#") + ".json")


def _load_groups(context):
    """Recupera grupos ya capturados tras una interrupción."""

    groups = context.setdefault("cwl_groups", {})
    for season in context["seasons"]:
        manifest_path = _season_root(context, season) / "manifest.json"
        if not manifest_path.is_file():
            continue
        import json

        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for identifier, record in (manifest.get("groups") or {}).items():
            groups.setdefault(season, {})[identifier] = sorted(record.get("clan_tags") or [])
    return groups


def extract(context):
    """Consulta ClashKing para las solicitudes reclamadas del run."""

    pending = requests(context)
    if not pending:
        return 0

    # El pipeline persiste el directorio de captura aunque no haya nuevas guerras.
    capture_root = resolve_data_path(context["capture_root"])
    capture_root.mkdir(parents=True, exist_ok=True)

    usage = RequestUsage.from_dict(context.get("api_usage"))
    deadline = _deadline(context)
    attempted = context.setdefault("cwl_attempted", [])
    groups = _load_groups(context)
    unavailable = context.setdefault("cwl_unavailable", {})
    failures = context.setdefault("cwl_failures", {})
    expected = context.setdefault("cwl_expected_rounds", {})
    # Cache de grupos ya consultados en este run: varios clanes pueden
    # pertenecer al mismo grupo y no debe consultarse dos veces.
    fetched = {}
    client = clashk_cwl.ClashKingClient()

    tags = [request["clan_tag"] for request in pending]
    seasons = sorted({month for request in pending for month in request["months"]})
    try:
        coverage = clashk_cwl.existing_coverage(tags, seasons)
    except Exception as error:
        print("Aviso: cobertura CWL no disponible:", error)
        coverage = {}

    with request_budget(usage):
        for request in pending:
            tag = request["clan_tag"]
            if tag in attempted:
                continue
            if utc_now() >= deadline or (
                usage.limit is not None and usage.requests >= usage.limit
            ):
                break

            # Cobertura persistente (Databricks) antes de consultar ClashKing:
            # temporadas completas no se vuelven a descargar.
            missing = []
            for season in request["months"]:
                current = coverage.get((tag, season), 0)
                if current >= clashk_cwl.DEFAULT_ROUNDS:
                    expected[f"{tag}|{season}"] = current
                else:
                    missing.append(season)
            if not missing:
                attempted.append(tag)
                save_context(context)
                continue

            try:
                available = clashk_cwl.seasons(tag, client)
            except clashk_cwl.SeasonUnavailable:
                available = {}
            except clashk_cwl.CwlProviderError as error:
                failures[tag] = {"season": None, "error": str(error)}
                context["api_usage"] = usage.as_dict()
                save_context(context)
                continue
            context["api_usage"] = usage.as_dict()
            save_context(context)

            for season in request["months"]:
                current = coverage.get((tag, season), 0)
                if current >= clashk_cwl.DEFAULT_ROUNDS:
                    continue

                if season not in available:
                    unavailable.setdefault(tag, {})[season] = "not_listed"
                    continue

                # Un grupo ya consultado en este run se reutiliza por sus
                # clanes, aunque la solicitud sea de otro tag.
                payload = None
                for cached_tag, seasons in fetched.items():
                    for cached_season, cached in seasons.items():
                        if cached_season == season and tag in cached.get("clans", []):
                            payload = cached["payload"]
                            break
                    if payload is not None:
                        break

                if payload is None:
                    if any(tag in clans for clans in groups.get(season, {}).values()):
                        continue
                    if utc_now() >= deadline or (
                        usage.limit is not None and usage.requests >= usage.limit
                    ):
                        break
                    try:
                        payload = client.get(f"/v2/cwl/{quote(tag)}/group?season={season}")
                    except clashk_cwl.SeasonUnavailable:
                        unavailable.setdefault(tag, {})[season] = "provider_404"
                        continue
                    except clashk_cwl.CwlProviderError as error:
                        failures[tag] = {"season": season, "error": str(error)}
                        continue
                    clans = sorted({c.get("tag") for c in payload.get("clans") or [] if c.get("tag")})
                    fetched.setdefault(tag, {})[season] = {"payload": payload, "clans": clans}
                    context["api_usage"] = usage.as_dict()
                    save_context(context)
                else:
                    clans = sorted({c.get("tag") for c in payload.get("clans") or [] if c.get("tag")})

                # La cobertura esperada es por clan y temporada: cada clan
                # disputa una guerra por ronda, no las 28 del grupo completo.
                # Las rondas todavía no finalizadas cuentan para no asentar
                # una temporada incompleta como recuperada.
                rounds = clashk_cwl.clan_rounds(payload)
                expected[f"{tag}|{season}"] = rounds
                if current >= rounds:
                    continue

                try:
                    summary = clashk_cwl.capture_group(
                        tag, season, _season_root(context, season), client, payload=payload,
                    )
                except clashk_cwl.SeasonUnavailable:
                    unavailable.setdefault(tag, {})[season] = "provider_404"
                except clashk_cwl.ProviderAccessDenied as error:
                    failures[tag] = {"season": season, "error": str(error)}
                except clashk_cwl.RateLimited as error:
                    failures[tag] = {"season": season, "error": str(error)}
                    context["api_usage"] = usage.as_dict()
                    save_context(context)
                    break
                except (clashk_cwl.CwlProviderError, ValueError) as error:
                    failures[tag] = {"season": season, "error": str(error)}
                else:
                    groups.setdefault(season, {})[summary["group_id"]] = summary["clan_tags"]
                    context.setdefault("cwl_rounds", {})[season] = summary["rounds"]
                context["api_usage"] = usage.as_dict()
                save_context(context)

            attempted.append(tag)
            context["api_usage"] = usage.as_dict()
            save_context(context)

    return len(attempted)


def export_cycle(context):
    """Exporta cada temporada capturada con el contrato CWL existente."""

    from scripts.batches.ingestar_lote import single_runner
    from scripts.common.files import lock_root
    from scripts.export.export_cwl import export

    run_id = context["run_id"]
    root = resolve_data_path(context["capture_root"])

    from scripts.orchestration.pipeline_state import register_batch

    captured = [
        season for season in context["seasons"]
        if (root / season / "manifest.json").is_file()
    ]
    with single_runner():
        for season in captured:
            season_root = root / season
            with lock_root(season_root):
                folder = export(season_root, run_id=run_id)
            if folder is not None:
                register_batch(run_id, folder)

    from scripts.orchestration.pipeline_state import get_batches

    if captured and not get_batches(run_id):
        raise RuntimeError(
            "Hay capturas CWL exportadas pero ningún lote registrado; "
            "no se puede confirmar la recuperación sin carga en Bronze"
        )
    return None


def finished_wars(context, tag, season):
    """Guerras finalizadas de un clan en la captura de una temporada."""

    import json

    root = _season_root(context, season)
    index_path = root / "guerras_index.json"
    if not index_path.is_file():
        return 0
    index = json.loads(index_path.read_text(encoding="utf-8"))
    count = 0
    for war_tag, entry in (index.get("wars") or {}).items():
        if not entry.get("finished"):
            continue
        war_path = _war_path(root, entry, war_tag)
        if not war_path.is_file():
            continue
        war = json.loads(war_path.read_text(encoding="utf-8"))
        if tag in {war.get("clan", {}).get("tag"), war.get("opponent", {}).get("tag")}:
            count += 1
    return count


def classify(context, *, interrupted=False):
    """Resultado por solicitud: (request_id, status, last_month, attempted)."""

    attempted = set(context.get("cwl_attempted") or [])
    unavailable = context.get("cwl_unavailable") or {}
    failures = context.get("cwl_failures") or {}
    expected = context.get("cwl_expected_rounds") or {}
    outcomes = []

    tags = [request["clan_tag"] for request in requests(context)]
    seasons = sorted({month for request in requests(context) for month in request["months"]})
    coverage = {}
    if tags and seasons and not interrupted:
        try:
            coverage = clashk_cwl.existing_coverage(tags, seasons)
        except Exception as error:
            print("Aviso: cobertura CWL no disponible al asentar:", error)

    for request in requests(context):
        tag = request["clan_tag"]
        if tag not in attempted:
            outcomes.append((request["request_id"], "pending", None, False))
            continue
        if interrupted:
            outcomes.append((request["request_id"], "temporary_failure", None, True))
            continue

        statuses = {}
        for season in request["months"]:
            rounds = expected.get(f"{tag}|{season}") or context.get("cwl_rounds", {}).get(season) or clashk_cwl.DEFAULT_ROUNDS
            finished = max(coverage.get((tag, season), 0), finished_wars(context, tag, season))
            if season in unavailable.get(tag, {}):
                statuses[season] = "unavailable"
            elif finished >= rounds:
                statuses[season] = "recovered"
            elif (tag, season) in failures or tag in failures:
                statuses[season] = "temporary_failure"
            elif finished:
                statuses[season] = "partial"
            else:
                statuses[season] = "temporary_failure"

        values = set(statuses.values())
        recovered = [season for season, status in statuses.items() if status == "recovered"]
        last = max(recovered) if recovered else None
        if values == {"recovered"}:
            status = "recovered"
        elif values <= {"unavailable"}:
            status = "unavailable"
        elif "temporary_failure" in values and not recovered:
            status = "temporary_failure"
        else:
            status = "partial"
        outcomes.append((request["request_id"], status, last, True))

    return outcomes


def start_recovery_request(max_requests=3000, max_429_retries=2, max_clans=50):
    """Reclama solicitudes CWL y crea un run CWL acotado."""

    from uuid import uuid4

    from scripts.common.config import RUNS_ROOT
    from scripts.orchestration.pipeline_state import create_run
    from scripts.orchestration.run_context import create_context, relative_data_path
    from scripts.tracking.recovery_requests import (
        claim_requests,
        finalize_batch_requests,
        reconcile_orphaned_settled_requests,
        release_expired_requests,
    )

    reconcile_orphaned_settled_requests()
    release_expired_requests()

    run_id = str(uuid4())
    claim_expires_at = (utc_now() + timedelta(hours=CLAIM_HOURS)).isoformat()
    claimed = claim_requests(
        limit=max_clans,
        run_id=run_id,
        claim_expires_at=claim_expires_at,
        charge_attempt=False,
        kind="cwl",
    )
    if not claimed:
        return None

    from scripts.orchestration.warlog_historical import month_range

    prepared = []
    skipped = []
    for row in claimed:
        try:
            # CWL puede incluir el mes en curso: las guerras finalizadas de
            # la temporada actual ya están disponibles en el proveedor.
            # Se valida con el mes siguiente (no con el actual) para no
            # descartar la temporada en curso.
            months = month_range(row["months_from"], row["months_to"] or row["months_from"])
        except (TypeError, ValueError):
            skipped.append((row["request_id"], "temporary_failure", None, True))
            continue
        # No se usa last_recovered_month como criterio: puede existir un
        # hueco intermedio. La cobertura real se comprueba por temporada
        # durante la extracción (existing_coverage + guerras warEnded).
        prepared.append(dict(row, months=months))

    if skipped:
        finalize_batch_requests(run_id, skipped)
    if not prepared:
        return None

    seasons = sorted({month for request in prepared for month in request["months"]})
    capture_root = RUNS_ROOT / run_id / "captures"
    try:
        context = create_context(
            run_id,
            "cwl",
            seasons,
            capture_root,
            clans=[request["clan_tag"] for request in prepared],
            historical=True,
            api_budget=max_requests,
            max_429_retries=max_429_retries,
        )
        context["cwl_recovery_requests"] = prepared
        save_context(context)
        create_run(
            pipeline="cwl",
            capture_root=relative_data_path(capture_root),
            seasons=seasons,
            run_id=run_id,
            deadline_at=(utc_now() + timedelta(hours=1)).isoformat(),
        )
    except Exception:
        finalize_batch_requests(run_id, [
            (row["request_id"], "pending", None, False) for row in claimed
        ])
        raise

    return run_id


def prepare_recovery(args, result):
    """Prepara un run de recuperación CWL respetando la prioridad ordinaria."""

    from scripts.orchestration.pipeline_state import pending_runs
    from scripts.tracking.recovery_requests import recovery_due

    runs = pending_runs()
    if len(runs) > 1:
        raise RuntimeError("Existe más de un ciclo pendiente")

    if runs:
        run = runs[0]
        if run["pipeline"] == "cwl":
            from scripts.orchestration.run_context import load_context

            if load_context(run["run_id"]).get("cwl_recovery_requests"):
                return result(run["run_id"], "prepare")
        return {
            "action": "prepare",
            "flow": "cwl",
            "run_id": None,
            "has_work": False,
            "status": "NO_WORK",
        }

    if not recovery_due(
        interval_hours=getattr(args, "recovery_interval_hours", 0),
        kinds=("cwl",),
    ):
        return {
            "action": "prepare",
            "flow": "cwl",
            "run_id": None,
            "has_work": False,
            "status": "NO_WORK",
        }

    run_id = start_recovery_request(
        max_requests=args.max_requests,
        max_429_retries=args.max_429_retries,
        max_clans=getattr(args, "max_clans", 50),
    )
    if run_id is None:
        return {
            "action": "prepare",
            "flow": "cwl",
            "run_id": None,
            "has_work": False,
            "status": "NO_WORK",
        }

    return result(run_id, "prepare")
