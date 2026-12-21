"""Diagnóstico de solo lectura del esquema de control.

Comprueba la definición vigente de la constraint ``valid_run_status`` en
``control.pipeline_runs`` para el catálogo del entorno configurado. No
modifica nada: sirve para decidir si hay que aplicar
``06_fix_pipeline_runs_status_constraint`` en COC_Medallion.
"""

from scripts.common.config import CATALOG
from scripts.common.databricks import execute_sql

RUNS = f"{CATALOG}.control.pipeline_runs"


def constraint_clause(catalog):
    rows = execute_sql(f"""
        SELECT constraint_name, check_clause
        FROM system.information_schema.check_constraints
        WHERE constraint_catalog = '{catalog}'
          AND constraint_schema = 'control'
          AND constraint_name = 'valid_run_status'
    """)
    return rows[0] if rows else None


def main():
    print("Catálogo:", CATALOG)
    print("Tabla:", RUNS)

    columns = execute_sql(f"SHOW COLUMNS IN {RUNS}")
    names = {str(row[0]).lower() for row in columns}
    for required in ("run_attempts", "deadline_at"):
        print(f"Columna {required}:", "presente" if required in names else "AUSENTE")

    found = constraint_clause(CATALOG)
    if found is None:
        # Delta puede no exponer la constraint en information_schema:
        # buscarla también en la descripción extendida de la tabla.
        extended = " ".join(
            " ".join(str(cell) for cell in row if cell is not None)
            for row in execute_sql(f"DESCRIBE EXTENDED {RUNS}")
        )
        print("Constraint en DESCRIBE EXTENDED:", "valid_run_status" in extended)
        if "valid_run_status" not in extended:
            print("Constraint valid_run_status: no encontrada")
            print("Resultado: revisar manualmente (sin definición que corregir).")
            return 0
        clause = extended
    else:
        clause = str(found[1])
    index = clause.find("valid_run_status")
    print("Constraint valid_run_status:", clause[index:index + 120] if index >= 0 else clause)
    if "EXPIRED" in clause.upper():
        print("Resultado: correcta, incluye EXPIRED.")
    else:
        print("Resultado: DISCREPANCIA, no incluye EXPIRED (expire_run fallará).")
        print("Aplicar 06_fix_pipeline_runs_status_constraint en este catálogo.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
