"""Exportación incremental de temporadas disponibles."""

import argparse

from pathlib import Path

from scripts.common.calendar import months_to_process

from scripts.common.config import (
    EXPORT_ROOT,
    MONTH_GRACE_DAYS,
)

from scripts.common.files import lock_root

from scripts.batches.ingestar_lote import single_runner

from scripts.export.exportar_warlog_incremental import (
    exportar as export_warlog,
)

from scripts.export.exportar_guerras_detalladas import (
    exportar as export_details,
)


def export_seasons(
    endpoint,
    root,
    months,
    export_root=EXPORT_ROOT,
):
    batches = []

    for month in sorted(set(months)):
        print(f"\n=== Temporada {month} ===")

        if endpoint == "warlog":
            directory = root / month

            if not (directory / "manifest.json").is_file():
                print("No hay capturas disponibles.")
                continue

            with single_runner():
                with lock_root(directory):
                    batch = export_warlog(
                        directory,
                        month,
                        export_root,
                    )

        elif endpoint == "currentwar":
            if not (root / month).is_dir():
                print("No hay capturas disponibles.")
                continue

            with single_runner():
                with lock_root(root):
                    batch = export_details(
                        root,
                        month,
                        None,
                        export_root,
                    )

        else:
            raise ValueError("Endpoint no válido")

        if batch is not None:
            batches.append(batch)

    return batches


def main():
    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--endpoint",
        choices=["warlog", "currentwar"],
        required=True,
    )

    parser.add_argument(
        "--root",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--month",
        action="append",
    )

    parser.add_argument(
        "--export-root",
        type=Path,
        default=EXPORT_ROOT,
    )

    args = parser.parse_args()

    try:
        if not args.root.is_dir():
            raise ValueError(f"No existe {args.root}")

        months = args.month or months_to_process(
            grace_days=MONTH_GRACE_DAYS
        )

        print("Endpoint:", args.endpoint)
        print("Temporadas:", ", ".join(months))

        batches = export_seasons(
            args.endpoint,
            args.root,
            months,
            args.export_root,
        )

        print("\nLotes nuevos:", len(batches))

        for batch in batches:
            print(batch)

    except Exception as error:
        parser.exit(
            1,
            f"Error de exportación: {error}\n",
        )


if __name__ == "__main__":
    main()
