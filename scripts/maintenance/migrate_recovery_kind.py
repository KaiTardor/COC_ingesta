"""Migra la cola de recuperación a una solicitud por clan y modalidad.

Añade ``kind`` (warlog/cwl) sin recrear la tabla y marca las filas
existentes como ``warlog``. Es idempotente: si la columna ya existe solo
rellena los nulos. Por defecto muestra el plan; requiere ``--execute``.
"""

import argparse

from scripts.common.config import CATALOG
from scripts.common.databricks import execute_sql

TABLE = f"{CATALOG}.control.clan_war_recovery_requests"


def existing_columns():
    return {str(row[0]).lower() for row in execute_sql(f"SHOW COLUMNS IN {TABLE}")}


def migration_statements(columns):
    statements = []
    if "kind" not in columns:
        statements.append(f"ALTER TABLE {TABLE} ADD COLUMNS (kind STRING)")
    statements.append(
        f"UPDATE {TABLE} SET kind = 'warlog' WHERE kind IS NULL"
    )
    return statements


def summary():
    rows = execute_sql(f"""
        SELECT coalesce(kind, 'warlog') AS kind, request_status, count(*)
        FROM {TABLE}
        GROUP BY 1, 2
        ORDER BY 1, 2
    """)
    return [(row[0], row[1], int(row[2])) for row in rows]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", help="Aplica la migración (si no, solo muestra el plan)")
    args = parser.parse_args(argv)

    columns = existing_columns()
    statements = migration_statements(columns)

    print("Tabla:", TABLE)
    print("Columna kind:", "presente" if "kind" in columns else "ausente")
    for statement in statements:
        print(" -", statement)

    if not args.execute:
        print("Modo inspección. No se ha modificado Databricks.")
        return 0

    for statement in statements:
        execute_sql(statement)

    print("Migración aplicada.")
    for kind, status, count in summary():
        print(f"  {kind}/{status}: {count}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
