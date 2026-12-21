"""Captura histórica de CWL desde ClashKing reutilizando el layout existente.

El grupo de ClashKing ya contiene los objetos de guerra completos, así que
la captura se escribe con el mismo contrato que consume ``export_cwl``:
``manifest.json``, ``guerras_index.json``, ``league_group.json`` y
``guerras/<TAG>.json``. ``group_id`` y ``war_tag`` coinciden con la ingesta
oficial para deduplicar entre fuentes.
"""

import hashlib
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import quote

from scripts.common.api import current_usage
from scripts.extraction.cwl_collect import DIVISIONS, group_id

TAG_RE = r"#?[0289PYLQGRJCUV]+"
SEASON_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
DEFAULT_BASE_URL = "https://api.clashk.ing"
USER_AGENT = "ClanReport/1.0 (+https://github.com/KaiTardor/COC_ingesta)"
DEFAULT_ROUNDS = 7
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class CwlProviderError(RuntimeError):
    """Error temporal del proveedor; la temporada no se da por recuperada."""


class SeasonUnavailable(CwlProviderError):
    """El proveedor no tiene histórico para esa temporada (HTTP 404)."""


class ProviderAccessDenied(CwlProviderError):
    """HTTP 403: acceso denegado. No se intenta ningún mecanismo de evasión."""


class RateLimited(CwlProviderError):
    """Se agotaron los reintentos tras HTTP 429."""


def normalize_season(value):
    season = str(value or "")[:7]
    if not SEASON_RE.fullmatch(season):
        raise ValueError(f"Temporada no válida: {value!r}")
    return season


def _save(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    tmp.replace(path)


def _read(path, default=None):
    path = Path(path)
    if not path.is_file():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


class ClashKingClient:
    """Cliente mínimo con UA identificable, presupuesto compartido y backoff."""

    def __init__(self, base_url=None, *, timeout=30, sleep=time.sleep, session=None):
        self.base_url = (base_url or os.getenv("COC_CLASHK_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self.timeout = timeout
        self.sleep = sleep
        self.session = session

    def _request(self, url):
        if self.session is not None:
            return self.session.get(url, timeout=self.timeout, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        import requests

        return requests.get(
            url,
            timeout=self.timeout,
            headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        )

    def get(self, path):
        usage = current_usage()
        url = self.base_url + path
        for attempt in range(4):
            if usage is not None:
                usage.check()
                usage.requests += 1
            try:
                response = self._request(url)
            except Exception as error:
                if attempt == 3:
                    raise CwlProviderError(f"No se pudo consultar {path}: {error}") from error
                self.sleep(2 ** attempt)
                continue

            status = getattr(response, "status_code", 200)
            if status == 404:
                raise SeasonUnavailable(f"{path}: sin histórico en el proveedor")
            if status == 403:
                raise ProviderAccessDenied(f"{path}: acceso denegado (HTTP 403)")
            if status == 429:
                if usage is not None:
                    usage.retries_429 += 1
                    if usage.retries_429 > usage.max_429_retries:
                        raise RateLimited(f"{path}: HTTP 429 reintentado {usage.retries_429} veces")
                retry_after = getattr(response, "headers", {}).get("Retry-After")
                self.sleep(min(int(retry_after), 60) if str(retry_after or "").isdigit() else 2 ** attempt)
                continue
            if status in RETRYABLE_STATUS:
                if attempt == 3:
                    raise CwlProviderError(f"{path}: HTTP {status}")
                self.sleep(2 ** attempt)
                continue
            if status != 200:
                raise CwlProviderError(f"{path}: HTTP {status}")
            return response.json()

        raise CwlProviderError(f"{path}: reintentos agotados")


def seasons(tag, client):
    """Temporadas del proveedor normalizadas a YYYY-MM, con su agregado."""

    payload = client.get(f"/v2/cwl/{quote(tag)}/seasons")
    items = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        raise CwlProviderError("Respuesta de temporadas no válida")
    result = {}
    for item in items:
        if not isinstance(item, dict) or not item.get("season"):
            continue
        season = normalize_season(item["season"])
        result[season] = item
    return result


def expected_rounds(item=None):
    rounds = (item or {}).get("rounds") or {}
    total = sum(int(rounds.get(key) or 0) for key in ("won", "tied", "lost"))
    return total or DEFAULT_ROUNDS


def validate_war(war, clans, season):
    if not isinstance(war, dict):
        raise ValueError("Guerra no válida")
    if not war.get("tag"):
        raise ValueError("Guerra sin identificador")
    if war.get("season") and normalize_season(war["season"]) != season:
        raise ValueError(f"Temporada incoherente en {war['tag']}")
    sides = {war.get(side, {}).get("tag") for side in ("clan", "opponent")}
    if len(sides) != 2 or not sides.issubset(set(clans)):
        raise ValueError(f"Clanes incoherentes en {war['tag']}")
    if war.get("teamSize") not in (15, 30):
        raise ValueError(f"Tamaño de guerra no válido en {war['tag']}")
    for side in ("clan", "opponent"):
        members = war[side].get("members")
        if not isinstance(members, list) or not members:
            raise ValueError(f"Miembros ausentes en {war['tag']} ({side})")
    return True


def group_payload(war):
    """Normaliza la ronda al formato oficial (lista de tags, no objetos)."""

    rounds = []
    for entry in war.get("rounds") or []:
        tags = []
        for item in entry.get("warTags") or []:
            tag = item.get("tag") if isinstance(item, dict) else item
            if tag and tag != "#0":
                tags.append(tag)
        rounds.append({"warTags": tags})
    return rounds


def finished_war_tags(payload, clan_tag=None):
    """Guerras finalizadas según su estado individual, de un clan si se pide."""

    return [
        war.get("tag")
        for entry in (payload or {}).get("rounds") or []
        for war in entry.get("warTags") or []
        if isinstance(war, dict)
        and war.get("state") == "warEnded"
        and war.get("tag")
        and (
            clan_tag is None
            or clan_tag in {
                (war.get("clan") or {}).get("tag"),
                (war.get("opponent") or {}).get("tag"),
            }
        )
    ]


def clan_rounds(payload):
    """Rondas que disputa cada clan del grupo (una guerra por ronda)."""

    return len((payload or {}).get("rounds") or []) or DEFAULT_ROUNDS


def capture_group(tag, season, root, client, payload=None):
    """Descarga un grupo y escribe la captura reutilizable.

    ``payload`` permite reutilizar un grupo ya consultado para otro clan
    del mismo grupo. Devuelve el resumen; lanza ``SeasonUnavailable`` si
    el proveedor no tiene esa temporada y ``CwlProviderError`` si falla.
    """

    season = normalize_season(season)
    if payload is None:
        payload = client.get(f"/v2/cwl/{quote(tag)}/group?season={season}")
    if not isinstance(payload, dict):
        raise CwlProviderError("Grupo no válido")

    clans = sorted({c.get("tag") for c in payload.get("clans") or [] if c.get("tag")})
    if len(clans) < 2:
        raise CwlProviderError("Grupo sin clanes")

    league = payload.get("warLeague") or {}
    league_name = league.get("name")
    division_slug = dict((name, slug) for slug, name in DIVISIONS).get(league_name)
    if not division_slug:
        raise ValueError(f"Liga desconocida: {league_name!r}")

    league_id = str(league.get("id") or "")
    if not league_id.isdigit():
        raise ValueError("ID de liga no válido")

    identifier = group_id(season, clans)
    root = Path(root)
    manifest_path = root / "manifest.json"
    index_path = root / "guerras_index.json"
    manifest = _read(manifest_path, {"season": season, "groups": {}, "archived": {}, "league_ids_by_name": {}})
    index = _read(index_path, {"season": season, "wars": {}})
    if manifest.get("season") != season or index.get("season") != season:
        raise ValueError("Captura de otra temporada")

    record = manifest["groups"].get(identifier) or {}
    used = {r.get("group_folder") for r in manifest["groups"].values() if r.get("league_id") == league_id}
    folder = record.get("group_folder")
    if not folder:
        ordinal = 1
        while f"grupo_{ordinal:03d}" in used:
            ordinal += 1
        folder = f"grupo_{ordinal:03d}"

    record.update({
        "group_id": identifier,
        "season": season,
        "division_slug": division_slug,
        "division_name": league_name,
        "league_id": league_id,
        "group_folder": folder,
        "clan_tags": clans,
        "wars": record.get("wars") or {},
        "season_month": season,
        "verification_status": "verified",
        "source": "clashking",
    })

    group_folder = root / league_id / folder
    group_folder.mkdir(parents=True, exist_ok=True)
    _save(group_folder / "league_group.json", {
        **payload,
        "season": season,
        "rounds": group_payload(payload),
        "clans": payload.get("clans") or [],
    })

    finished = 0
    pending = 0
    wars = {}
    for round_number, entry in enumerate(payload.get("rounds") or [], 1):
        for war in entry.get("warTags") or []:
            if not isinstance(war, dict):
                continue
            war_tag = war.get("tag")
            if not war_tag or war_tag == "#0":
                continue
            if war_tag in wars:
                raise ValueError(f"Guerra repetida: {war_tag}")
            validate_war(war, clans, season)
            wars[war_tag] = round_number
            state = war.get("state")
            saved = state == "warEnded"
            if saved:
                finished += 1
            else:
                pending += 1
            _save(group_folder / "guerras" / f"{war_tag.lstrip('#')}.json", war)
            index["wars"][war_tag] = {
                "group_id": identifier,
                "season": season,
                "round": round_number,
                "finished": saved,
                "saved": True,
            }
            record["wars"][war_tag] = round_number

    manifest["groups"][identifier] = record
    manifest.setdefault("league_ids_by_name", {})[league_name] = league_id
    _save(manifest_path, manifest)
    _save(index_path, index)

    return {
        "group_id": identifier,
        "season": season,
        "clan_tags": clans,
        "rounds": len(payload.get("rounds") or []),
        "wars": len(wars),
        "finished": finished,
        "pending": pending,
    }


def coverage_sql(tags, seasons):
    """Conteo de guerras CWL finalizadas ya cargadas por clan/temporada."""

    from scripts.common.config import CATALOG

    tag_values = ", ".join(f"'{tag}'" for tag in sorted(set(tags)))
    season_values = ", ".join(f"'{normalize_season(season)}'" for season in sorted(set(seasons)))
    if not tag_values or not season_values:
        return None

    return f"""
    SELECT clan_tag, season, count(DISTINCT war_tag) AS finished_wars
    FROM (
        SELECT
            explode(array(record:payload.clan.tag::string, record:payload.opponent.tag::string)) AS clan_tag,
            record:season::string AS season,
            record:war_tag::string AS war_tag
        FROM {CATALOG}.bronze.cwl_wars_raw
        WHERE record:season::string IN ({season_values})
          AND record:payload.state::string = 'warEnded'
          AND record:payload.clan.members IS NOT NULL
          AND record:payload.opponent.members IS NOT NULL
    )
    WHERE clan_tag IN ({tag_values})
    GROUP BY clan_tag, season
    """


def existing_coverage(tags, seasons):
    """{(clan, temporada): guerras finalizadas} consultando Databricks."""

    sql = coverage_sql(tags, seasons)
    if sql is None:
        return {}

    from scripts.common.databricks import execute_sql

    return {(row[0], row[1]): int(row[2]) for row in execute_sql(sql)}
