
#!/usr/bin/env python3
"""Captura el detalle individual de las guerras normales."""

import argparse
import hashlib
import json
import os
import sys

from datetime import datetime, timezone
from getpass import getpass
from pathlib import Path
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import quote

from scripts.buscar_guerras_normales import (
    BASE,
    clan_tags,
    fetch_json,
    lock_root,
    write_json_atomically,
)


def utc_now():
    return datetime.now(
        timezone.utc
    ).isoformat()


def parse_api_time(value):
    fmt = (
        "%Y%m%dT%H%M%S.%fZ"
        if "." in value
        else "%Y%m%dT%H%M%SZ"
    )

    return datetime.strptime(
        value,
        fmt,
    ).replace(
        tzinfo=timezone.utc
    )


def current_war(tag, token):
    url = (
        f"{BASE}/clans/"
        f"{quote(tag, safe='')}/currentwar"
    )

    return fetch_json(
        url,
        token,
    )


def build_record(payload, queried_tag):
    state = payload.get("state")

    if state not in {
        "preparation",
        "inWar",
        "warEnded",
    }:
        return None

    if payload.get("attacksPerMember") != 2:
        return None

    clan = payload.get("clan") or {}
    opponent = payload.get("opponent") or {}

    clan_tag = clan.get("tag")
    opponent_tag = opponent.get("tag")

    if not clan_tag or not opponent_tag:
        return None

    if clan_tag == opponent_tag:
        raise ValueError(
            "Los dos clanes son iguales"
        )

    end_time = parse_api_time(
        payload["endTime"]
    )

    end_time_utc = end_time.isoformat(
        timespec="microseconds"
    )

    clan_a, clan_b = sorted(
        (clan_tag, opponent_tag)
    )

    war_id = (
        f"{end_time_utc}|{clan_a}|{clan_b}"
    )

    return {
        "season": end_time.strftime("%Y-%m"),
        "war_id": war_id,
        "clan_tag": clan_tag,
        "opponent_tag": opponent_tag,
        "queried_clan_tag": queried_tag,
        "end_time_utc": end_time_utc,
        "fetched_at_utc": utc_now(),
        "war_state": state,
        "payload": payload,
    }


def save_capture(root, record):
    war_key = hashlib.sha256(
        record["war_id"].encode("utf-8")
    ).hexdigest()

    directory = (
        root
        / record["season"]
        / war_key
    )

    directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    payload_json = json.dumps(
        record["payload"],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )

    capture_hash = hashlib.sha256(
        payload_json.encode("utf-8")
    ).hexdigest()

    destination = (
        directory / f"{capture_hash}.json"
    )

    if destination.exists():
        return False

    write_json_atomically(
        destination,
        record,
    )

    return True


def capture_clan(root, tag, token):
    coverage = {
        "clan_tag": tag,
        "fetched_at_utc": utc_now(),
        "status": "ok",
        "war_state": None,
        "war_id": None,
        "saved": False,
        "error_reason": None,
    }

    try:
        payload = current_war(
            tag,
            token,
        )

        coverage["war_state"] = payload.get(
            "state"
        )

        record = build_record(
            payload,
            tag,
        )

        if record is not None:
            coverage["war_id"] = record["war_id"]

            coverage["saved"] = save_capture(
                root,
                record,
            )

    except HTTPError as error:
        try:
            reason = json.load(error).get(
                "reason"
            )

        except (ValueError, AttributeError):
            reason = None

        if (
            error.code == 401
            or reason in {
                "accessDenied.invalidIp",
                "accessDenied.invalidToken",
            }
        ):
            raise RuntimeError(
                "Revisa las credenciales de la API"
            ) from None

        coverage["status"] = f"http_{error.code}"
        coverage["error_reason"] = reason

    except (
        URLError,
        TimeoutError,
        ValueError,
        KeyError,
    ) as error:

        coverage["status"] = "error"
        coverage["error_reason"] = str(error)

    return coverage


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    source = parser.add_mutually_exclusive_group(
        required=True
    )

    source.add_argument(
        "--groups",
        type=Path,
        help="Ruta al groups.ndjson",
    )

    source.add_argument(
        "--tracking",
        action="store_true",
        help="Consultar clanes activos desde Databricks",
    )

    parser.add_argument(
        "--month",
        required=True,
    )

    parser.add_argument(
        "--root",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--max-clans",
        type=int,
        default=None,
    )

    parser.add_argument(
        "--delay",
        type=float,
        default=1.0,
    )

    args = parser.parse_args()

    if args.max_clans is None:
        args.max_clans = (
            0 if args.tracking else 10
        )

    if args.max_clans < 0:
        parser.error(
            "--max-clans debe ser >= 0"
        )

    if args.delay < 0:
        parser.error(
            "--delay debe ser >= 0"
        )

    try:
        month = datetime.strptime(
            args.month,
            "%Y-%m",
        ).strftime("%Y-%m")

        if args.tracking:
            from scripts.gestionar_tracking import (
                pending_clans,
            )

            tags = pending_clans(
                "currentwar",
                limit=args.max_clans,
            )

        else:
            tags = clan_tags(
                args.groups,
                month,
            )

            if args.max_clans:
                tags = tags[:args.max_clans]

    except Exception as error:
        parser.error(str(error))

    if not tags:
        if args.tracking:
            print(
                "No hay clanes pendientes de consulta."
            )
            return 0

        parser.error(
            "No se encontraron clanes"
        )

    token = (
        os.getenv("COC_API_TOKEN")
        or getpass("Token API: ")
    ).strip()

    if not token:
        parser.error(
            "Token no disponible"
        )

    results = []

    with lock_root(args.root):

        for index, tag in enumerate(tags, 1):
            coverage = capture_clan(
                args.root,
                tag,
                token,
            )

            results.append(coverage)

            print(
                f"[{index}/{len(tags)}] "
                f"{tag} | "
                f"{coverage['status']} | "
                f"{coverage['war_state']} | "
                f"nueva captura={coverage['saved']}",
                flush=True,
            )

            if coverage["status"] == "http_429":
                print(
                    "Límite API alcanzado; "
                    "se detiene el ciclo."
                )
                break

            if index < len(tags):
                sleep(args.delay)

        coverage_dir = (
            args.root / "_coverage"
        )

        coverage_dir.mkdir(
            exist_ok=True
        )

        run_id = datetime.now(
            timezone.utc
        ).strftime(
            "%Y%m%dT%H%M%S%fZ"
        )

        write_json_atomically(
            coverage_dir / f"{run_id}.json",
            results,
        )

    print(
        f"Clanes consultados: {len(results)}"
    )

    print(
        "Capturas nuevas:",
        sum(
            r["saved"]
            for r in results
        ),
    )

    print(
        "Errores:",
        sum(
            r["status"] != "ok"
            for r in results
        ),
    )

    return int(
        len(results) != len(tags)
        or any(
            r["status"] not in {
                "ok",
                "http_403",
                "http_404",
            }
            for r in results
        )
        or not any(
            r["status"] == "ok"
            for r in results
        )
    )


if __name__ == "__main__":
    sys.exit(main())
