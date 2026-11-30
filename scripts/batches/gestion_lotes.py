"""Utilidades para gestionar los identificadores de lote."""

import argparse
import re

from datetime import datetime
from pathlib import Path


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

    next_number = max(numbers, default=0) + 1

    return f"lote_{next_number:03d}"


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--root",
        type=Path,
        default=Path("export"),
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