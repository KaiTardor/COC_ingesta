"""Configuración compartida del pipeline de Clash of Clans."""

import os

from datetime import timedelta
from pathlib import Path

from dotenv import load_dotenv


# Rutas del proyecto
PROJECT_ROOT = Path(__file__).resolve().parents[2]

ENV_PATH = PROJECT_ROOT / ".env"

load_dotenv(ENV_PATH)


# API de Clash of Clans
BASE = os.getenv(
    "COC_API_BASE_URL",
    "https://api.clashofclans.com/v1",
).rstrip("/")


# Databricks
CATALOG = os.getenv(
    "COC_DATABRICKS_CATALOG",
    "dev_coc",
)

RAW_CATALOG = os.getenv(
    "COC_DATABRICKS_RAW_CATALOG",
    CATALOG,
)

WAREHOUSE_ID = os.getenv(
    "COC_DATABRICKS_WAREHOUSE_ID"
)


# Endpoints monitorizados
ENDPOINTS = {
    "warlog",
    "currentwar",
}


# Frecuencias de extracción
WARLOG_INTERVAL = timedelta(hours=24)

CURRENTWAR_INTERVAL = timedelta(hours=12)

INACCESSIBLE_INTERVAL = timedelta(days=7)

ERROR_INTERVAL = timedelta(hours=1)

WAR_END_MARGIN = timedelta(minutes=5)


# Seguimiento de clanes
MIN_WARS = 5

ACTIVITY_WINDOW_DAYS = 30

TRACKING_DAYS = 60

USER_TRACKING_DAYS = 30

# Directorios de datos
DATA_ROOT = PROJECT_ROOT / "data"

CWL_ROOT = DATA_ROOT / "cwl"

WARLOG_ROOT = DATA_ROOT / "wars"

WAR_DETAILS_ROOT = DATA_ROOT / "war_details"

EXPORT_ROOT = DATA_ROOT / "export"


# Bloqueos compartidos
LOCK_ROOT = DATA_ROOT / ".locks"


# Gestión de temporadas
MONTH_GRACE_DAYS = 7


# Jobs de Databricks
BRONZE_JOB_ID = os.getenv(
    "COC_DATABRICKS_BRONZE_JOB_ID"
)

DBT_JOB_ID = os.getenv(
    "COC_DATABRICKS_DBT_JOB_ID"
)

JOB_TIMEOUT_MINUTES = 60


# Recuperación de jobs
MAX_JOB_ATTEMPTS = 3


# Contextos locales de ejecución
RUNS_ROOT = DATA_ROOT / "runs"
