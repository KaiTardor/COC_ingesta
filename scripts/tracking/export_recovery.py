"""Exporta el estado público de recuperación para ClanReport.

Solo se publican campos de alto nivel (clan, estado, ventana y
checkpoint). Nunca se exportan run_id, intentos, mensajes de error ni
detalles operativos.
"""

import argparse
import json

from pathlib import Path

from scripts.common.calendar import utc_now
from scripts.common.databricks import execute_sql
from scripts.tracking.recovery_requests import (
    PUBLIC_COLUMNS,
    public_status_sql,
    recovery_lookback_months,
)


NOTE = (
    "Ventana reciente de recuperación automática. "
    "ClanReport muestra el histórico completo disponible."
)


def public_rows(limit=0):
    rows = execute_sql(public_status_sql(limit))

    return [
        dict(zip(PUBLIC_COLUMNS, row))
        for row in rows
    ]


def build_document(limit=0):
    return {
        "generated_at_utc": utc_now().isoformat(),
        "lookback_months": recovery_lookback_months(),
        "note": NOTE,
        "rows": public_rows(limit),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()

    if args.limit < 0:
        parser.error("Límite no válido")

    document = build_document(args.limit)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(document, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print(f"Estado público exportado: {args.out}")


if __name__ == "__main__":
    main()
