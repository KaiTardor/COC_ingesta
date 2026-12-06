"""Consulta el archivo de CWL para los clanes en seguimiento vigente."""

import argparse
import json
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import urlopen

from scripts.orchestration.pipeline_state import validate_season
from scripts.tracking.gestionar_tracking import cwl_tracked_clans

ARCHIVE = "https://api.clashk.ing/v2/cwl"


def archive_group(tag, season):
    url = f"{ARCHIVE}/{quote(tag, safe='')}/group?{urlencode({'season': season})}"
    try:
        with urlopen(url, timeout=30) as response:
            return json.load(response)
    except HTTPError as error:
        if error.code == 404:
            return None
        if error.code == 403:
            raise
        raise RuntimeError(f"ClashKing respondió HTTP {error.code} para {tag}") from error


def group_coverage(group, tag, season):
    if group is None:
        return "Sin grupo en el archivo", 0, 0, "—"
    if group.get("season") != season or not any(
        clan.get("tag") == tag for clan in group.get("clans", [])
    ):
        raise ValueError(f"Grupo incompatible con {tag} y {season}")

    wars = {}
    for round_data in group.get("rounds", []):
        for war in round_data.get("warTags", []):
            if not isinstance(war, dict) or war.get("state") != "warEnded":
                continue
            if war.get("season", season) != season or not war.get("tag"):
                raise ValueError("Guerra sin etiqueta o de otra temporada")
            for side in (war.get("clan") or {}, war.get("opponent") or {}):
                if side.get("tag") == tag:
                    wars[war["tag"]] = sum(
                        len(member.get("attacks") or [])
                        for member in side.get("members", [])
                    )

    league = group.get("warLeague") or {}
    league_label = str(league.get("name") or league.get("id") or "Sin verificar")
    # Keep provider-supplied values as plain text in the job summary.
    league_label = re.sub(r"[^\w .-]", "", league_label)
    return "Grupo disponible", len(wars), sum(wars.values()), league_label


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", required=True)
    parser.add_argument("--limit", type=int, default=5)
    args = parser.parse_args()
    try:
        validate_season(args.season)
        tags = cwl_tracked_clans(limit=args.limit)
        print(f"## Archivo CWL de {args.season}", flush=True)
        print(f"\nClanes activos previstos: {len(tags)}\n", flush=True)
        print("| Clan | Archivo | Guerras propias | Ataques propios | División |", flush=True)
        print("|---|---|---:|---:|---|", flush=True)
        blocked = available = 0
        for tag in tags:
            if not re.fullmatch(r"#[0289PYLQGRJCUV]+", tag):
                raise ValueError("Tag inválido en el seguimiento")
            try:
                group = archive_group(tag, args.season)
            except HTTPError as error:
                if error.code != 403:
                    raise
                blocked += 1
                print(f"| {tag} | Acceso bloqueado (HTTP 403) | — | — | — |", flush=True)
            else:
                status, wars, attacks, league = group_coverage(group, tag, args.season)
                available += group is not None
                print(f"| {tag} | {status} | {wars} | {attacks} | {league} |", flush=True)
            time.sleep(0.5)

        checked = len(tags) - blocked
        print(f"\nClanes con consulta completada: {checked}/{len(tags)}.", flush=True)
        print(f"Con grupo: {available}. Sin grupo: {checked - available}.", flush=True)
        print(f"Cobertura sin verificar por acceso bloqueado: {blocked}.", flush=True)
    except (RuntimeError, ValueError, URLError, TimeoutError) as error:
        print(f"\nConsulta detenida: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
