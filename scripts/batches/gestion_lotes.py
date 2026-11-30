"""Utilidades para gestionar los identificadores de lote."""

import argparse
import re

from datetime import datetime
from pathlib import Path

from scripts.common.config import EXPORT_ROOT, RUNS_ROOT
from scripts.common.files import read_json


def reserved_batches(export_root, month):
    if export_root.resolve() != EXPORT_ROOT.resolve():
        return {}

    reserved = {}

    for path in RUNS_ROOT.glob("*/context.json"):
        context = read_json(path)

        for key in context["reserved_batches"]:
            season, batch = key.split("/")

            if season != month:
                continue

            owner = context["run_id"]

            if batch in reserved and reserved[batch] != owner:
                raise RuntimeError(
                    f"Reserva duplicada: {season}/{batch}"
                )

            reserved[batch] = owner

    return reserved


def next_batch(export_root, month):
    season_path = export_root / month

    numbers = []

    if season_path.exists():
        for path in season_path.iterdir():
            if not path.is_dir():
                continue

            match = re.fullmatch(
                r"lote_(\d+)",
                path.name,
            )

            if match:
                numbers.append(int(match.group(1)))

    for batch in reserved_batches(export_root, month):
        numbers.append(int(batch[5:]))

    next_number = max(numbers, default=0) + 1

    return f"lote_{next_number:03d}"


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--root",
        type=Path,
        default=EXPORT_ROOT,
    )

    parser.add_argument(
        "--month",
        required=True,
    )

    args = parser.parse_args()

    try:
        month = datetime.strptime(
            args.month,
            "%Y-%m",
        ).strftime("%Y-%m")

        print(next_batch(args.root, month))

    except (OSError, ValueError) as error:
        parser.exit(1, f"Error: {error}\n")


if __name__ == "__main__":
    main()