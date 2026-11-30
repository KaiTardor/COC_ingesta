#!/usr/bin/env python3
"""Recupera lotes locales pendientes de cierre o transferencia."""

import argparse
import json
import re
import subprocess
import sys

from pathlib import Path

from scripts.ingestar_lote import FILES


def detect_kind(folder):
    manifest_path = folder / "manifest_ingesta.json"

    if manifest_path.is_file():
        manifest = json.loads(
            manifest_path.read_text(encoding="utf-8")
        )

        kind = manifest["kind"]

        if kind not in FILES:
            raise ValueError(f"Tipo de lote desconocido: {kind}")

        return kind

    existing_files = {
        path.name
        for path in folder.glob("*.ndjson")
    }

    matches = [
        kind
        for kind, files in FILES.items()
        if existing_files == set(files)
    ]

    if len(matches) != 1:
        raise ValueError(
            f"Lote incompleto o desconocido: {folder}"
        )

    return matches[0]


def discover_batches(root, month=None, kind=None):
    batches = []

    for season in sorted(root.iterdir()):
        if not season.is_dir():
            continue

        if not re.fullmatch(
            r"\d{4}-(0[1-9]|1[0-2])",
            season.name,
        ):
            continue

        if month and season.name != month:
            continue

        for folder in sorted(season.iterdir()):
            if not folder.is_dir():
                continue

            if not re.fullmatch(
                r"lote_\d+",
                folder.name,
            ):
                continue

            batch_kind = detect_kind(folder)

            if kind and batch_kind != kind:
                continue

            batches.append((
                folder,
                season.name,
                folder.name,
                batch_kind,
            ))

    return batches


def run_action(action, folder, season, batch, kind):
    subprocess.run(
        [
            sys.executable,
            "-m",
            "scripts.ingestar_lote",
            action,
            str(folder),
            season,
            batch,
            kind,
        ],
        check=True,
    )


def recover_batch(folder, season, batch, kind, execute):
    closed = (
        folder / "manifest_ingesta.json"
    ).is_file()

    status = "CLOSED" if closed else "GENERATED"

    print(
        f"{season}/{batch} | {kind} | {status}",
        flush=True,
    )

    if not execute:
        return

    if not closed:
        run_action(
            "cerrar",
            folder,
            season,
            batch,
            kind,
        )

    run_action(
        "subir",
        folder,
        season,
        batch,
        kind,
    )


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--root",
        type=Path,
        default=Path("export"),
    )

    parser.add_argument("--month")

    parser.add_argument(
        "--kind",
        choices=FILES,
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    args = parser.parse_args()

    try:
        batches = discover_batches(
            args.root,
            args.month,
            args.kind,
        )

        print(f"Lotes encontrados: {len(batches)}")

        for folder, season, batch, kind in batches:
            recover_batch(
                folder,
                season,
                batch,
                kind,
                args.execute,
            )

        if not args.execute:
            print(
                "Modo inspección. "
                "No se ha modificado ningún lote."
            )

    except (
        OSError,
        ValueError,
        KeyError,
        subprocess.CalledProcessError,
    ) as error:
        parser.exit(
            1,
            f"Recuperación detenida: {error}\n",
        )


if __name__ == "__main__":
    main()