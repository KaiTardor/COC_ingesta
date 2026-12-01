
#!/usr/bin/env python3
"""Exporta incrementalmente guerras normales finalizadas."""

import argparse
import hashlib
import json

from datetime import datetime
from pathlib import Path

from scripts.common.files import lock_root
from scripts.batches.ingestar_lote import inventory, single_runner

from scripts.common.config import EXPORT_ROOT

from scripts.batches.publicar_lote import publish_batch


FILENAME = "normal_war_details.ndjson"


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


def capture_time(record):
    value = datetime.fromisoformat(
        record["fetched_at_utc"]
    )

    if value.tzinfo is None:
        raise ValueError(
            "La fecha de captura no tiene zona horaria"
        )

    return value


def content_hash(record):
    payload = dict(record["payload"])

    # Ambas perspectivas representan la misma guerra.
    sides = sorted(
        [payload.pop("clan"), payload.pop("opponent")],
        key=lambda side: side["tag"],
    )

    payload["sides"] = sides

    content = {
        "war_id": record["war_id"],
        "season": record["season"],
        "war_state": record["war_state"],
        "payload": payload,
    }

    encoded = json.dumps(
        content,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


def capture_rank(record):
    return (
        capture_time(record),
        content_hash(record),
    )


def select_latest_captures(captures):
    selected = {}

    for path, record in captures:
        war_id = record["war_id"]
        rank = capture_rank(record)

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


def read_exported_batches(export_root, month):
    exported = {}

    for folder in sorted(
        (export_root / month).glob("lote_*")
    ):
        if not folder.is_dir():
            continue

        manifest_path = folder / "manifest_ingesta.json"
        data_path = folder / FILENAME

        if not manifest_path.is_file():
            if data_path.exists():
                raise ValueError(
                    f"Lote detallado pendiente de cerrar: {folder}"
                )
            continue

        with manifest_path.open(
            encoding="utf-8"
        ) as stream:
            manifest = json.load(stream)

        if manifest["kind"] != "normal_details":
            continue

        expected_manifest = inventory(
            folder,
            month,
            folder.name,
            "normal_details",
        )

        if manifest != expected_manifest:
            raise ValueError(
                f"Lote cerrado modificado: {folder}"
            )

        with data_path.open(
            encoding="utf-8"
        ) as stream:
            for line in stream:
                if not line.strip():
                    continue

                record = json.loads(line)

                war_id = record["war_id"]
                rank = capture_rank(record)

                previous = exported.get(war_id)

                if previous is None or rank > previous:
                    exported[war_id] = rank

    return exported


def select_pending_captures(selected, exported):
    pending = []

    stats = {
        "new": 0,
        "modified": 0,
        "unchanged": 0,
        "older": 0,
    }

    for path, record in selected:
        war_id = record["war_id"]
        rank = capture_rank(record)

        previous = exported.get(war_id)

        if previous is None:
            pending.append((path, record))
            stats["new"] += 1

        elif rank[1] == previous[1]:
            stats["unchanged"] += 1

        elif rank > previous:
            pending.append((path, record))
            stats["modified"] += 1

        else:
            stats["older"] += 1

    return pending, stats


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


def exportar(root, month, out, export_root, run_id=None):
    captures = read_captures(root, month)
    selected = select_latest_captures(captures)
    from scripts.common.remote_export_index import (
        enabled,
        previous_details,
    )

    if enabled():
        exported = previous_details(month, selected)
    else:
        exported = read_exported_batches(export_root, month)

    pending, stats = select_pending_captures(
        selected,
        exported,
    )

    print(f"Temporada: {month}")
    print(f"Capturas finalizadas: {len(captures)}")
    print(f"Guerras disponibles: {len(selected)}")
    print(f"Guerras previamente exportadas: {len(exported)}")
    print(f"Guerras nuevas: {stats['new']}")
    print(f"Guerras modificadas: {stats['modified']}")
    print(f"Guerras sin cambios: {stats['unchanged']}")
    print(f"Capturas antiguas ignoradas: {stats['older']}")

    if not pending:
        print("Sin cambios. No se genera ningún lote.")
        return

    players = set()
    participations = 0
    attacks = 0

    with publish_batch(
        export_root,
        month,
        "normal_details",
        batch=out.name if out is not None else None,
        run_id=run_id,
    ) as (temporary, batch_path):

        with (temporary / FILENAME).open(
            "w",
            encoding="utf-8",
        ) as stream:

            for path, record in sorted(
                pending,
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

    destination = batch_path / FILENAME

    print(f"Guerras exportadas: {len(pending)}")
    print(f"Jugadores distintos: {len(players)}")
    print(f"Participaciones: {participations}")
    print(f"Ataques: {attacks}")
    print(f"Archivo: {destination}")
    return batch_path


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
        default=None,
    )

    parser.add_argument(
        "--export-root",
        type=Path,
        default=EXPORT_ROOT,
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

        export_root = args.export_root.resolve()
        out = args.out.resolve() if args.out else None

        if out is not None and out.parent != export_root / month:
            raise ValueError(
                "El lote debe estar dentro de "
                f"{export_root / month}"
            )

        if out is not None and not (
            out.name.startswith("lote_")
            and out.name[5:].isdigit()
        ):
            raise ValueError(
                "El lote debe seguir el formato lote_001"
            )

        with single_runner():
            with lock_root(args.root):
                exportar(
                    args.root,
                    month,
                    out,
                    export_root,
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
