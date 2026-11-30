#!/usr/bin/env python3
"""Exporta guerras normales finalizadas con detalle individual."""

import argparse
import json

from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile

from scripts.buscar_guerras_normales import lock_root


def read_captures(root, month):
    captures = []

    for path in sorted(root.glob(f"{month}/*/*.json")):
        with path.open(encoding="utf-8") as stream:
            record = json.load(stream)

        if record["season"] != month:
            raise ValueError(f"Temporada incorrecta: {path}")

        if record["war_state"] != "warEnded":
            continue

        if record["payload"].get("state") != "warEnded":
            raise ValueError(f"Estado incoherente: {path}")

        captures.append((path, record))

    return captures


def select_latest_captures(captures):
    selected = {}

    for path, record in captures:
        war_id = record["war_id"]

        captured_at = datetime.fromisoformat(
            record["fetched_at_utc"]
        )

        rank = (
            captured_at,
            path.as_posix(),
        )

        previous = selected.get(war_id)

        if previous is None or rank > previous[0]:
            selected[war_id] = (
                rank,
                path,
                record,
            )

    return [
        (path, record)
        for _, path, record in selected.values()
    ]


def export_row(root, path, record):
    return {
        "season": record["season"],
        "war_id": record["war_id"],
        "clan_tag": record["clan_tag"],
        "opponent_tag": record["opponent_tag"],
        "queried_clan_tag": record["queried_clan_tag"],
        "end_time_utc": record["end_time_utc"],
        "fetched_at_utc": record["fetched_at_utc"],
        "war_state": record["war_state"],
        "source_path": path.relative_to(root).as_posix(),
        "payload": record["payload"],
    }


def exportar(root, month, out):
    captures = read_captures(root, month)
    selected = select_latest_captures(captures)

    if not selected:
        print("No hay guerras finalizadas para exportar.")
        return

    out.mkdir(parents=True, exist_ok=True)

    destination = out / "normal_war_details.ndjson"

    if destination.exists():
        raise FileExistsError(
            f"El fichero ya existe: {destination}"
        )

    players = set()
    participations = 0
    attacks = 0

    with NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=out,
        delete=False,
    ) as stream:

        temporary = Path(stream.name)

        try:
            for path, record in sorted(
                selected,
                key=lambda item: item[1]["war_id"],
            ):
                row = export_row(root, path, record)

                stream.write(
                    json.dumps(
                        row,
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ) + "\n"
                )

                payload = row["payload"]

                for side in ("clan", "opponent"):
                    members = payload[side].get(
                        "members", []
                    )

                    participations += len(members)

                    for member in members:
                        players.add(member["tag"])

                        attacks += len(
                            member.get("attacks", [])
                        )

            stream.close()
            temporary.replace(destination)

        finally:
            temporary.unlink(missing_ok=True)

    print(f"Temporada: {month}")
    print(f"Capturas finalizadas: {len(captures)}")
    print(f"Guerras exportadas: {len(selected)}")
    print(f"Jugadores distintos: {len(players)}")
    print(f"Participaciones: {participations}")
    print(f"Ataques: {attacks}")
    print(f"Archivo: {destination}")


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--root",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--month",
        required=True,
    )

    parser.add_argument(
        "--out",
        type=Path,
        required=True,
    )

    args = parser.parse_args()

    try:
        month = datetime.strptime(
            args.month,
            "%Y-%m",
        ).strftime("%Y-%m")

        if not args.root.is_dir():
            raise ValueError(
                f"No existe {args.root}"
            )

        with lock_root(args.root):
            exportar(
                args.root,
                month,
                args.out,
            )

    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        RuntimeError,
    ) as error:
        parser.exit(
            1,
            f"Exportación detenida: {error}\n",
        )


if __name__ == "__main__":
    main()