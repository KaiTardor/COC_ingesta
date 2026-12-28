# ClanReport · COC_ingesta

Pipeline de ingesta y orquestación de **ClanReport**, una plataforma independiente de analítica de clanes y jugadores de Clash of Clans, actualmente en fase beta.

**[Aplicación pública](https://app.clanreport.workers.dev)** · [Modelado de datos (COC_Medallion)](https://github.com/KaiTardor/COC_Medallion) · [Capa de consumo (COC_App)](https://github.com/KaiTardor/COC_App)

## Arquitectura

Este repositorio es responsable de la extracción de datos, el seguimiento de clanes, la gestión de lotes, la orquestación de los jobs de Databricks y la recuperación de ejecuciones. No contiene el modelado analítico ni el frontend.

```mermaid
flowchart LR
    API["API de Clash of Clans"]
    ARCH["Archivo CWL · ClashKing"]
    GH["GitHub Actions"]
    PY["Extracción Python"]
    LAND["Landing · Unity Catalog Volumes"]
    DB["Databricks · Bronze / dbt"]
    GOLD["Gold · snapshots Parquet"]
    WEB["ClanReport · Cloudflare"]
    REQ["Formulario · Worker / D1"]
    CTRL["Control · Delta Lake"]
    API --> PY
    ARCH --> PY
    GH --> PY --> LAND --> DB --> GOLD --> WEB
    GH <--> CTRL
    CTRL --> PY
    WEB --> REQ --> CTRL
```

La ejecución ordinaria utiliza runners temporales de GitHub Actions y almacenamiento remoto: no requiere mantener encendido un ordenador local.

## Fuentes y flujos

| Flujo | Datos | Comportamiento |
|---|---|---|
| CWL | Temporadas, grupos, rondas, clanes, participantes y ataques | Captura periódica de grupos y guerras; exportación acumulativa por temporada cuando hay cambios |
| Warlog | Resultados colectivos e histórico de guerras normales | Exportación incremental de perspectivas por clan y registro de cobertura |
| Currentwar | Alineaciones y ataques de guerras normales | Capturas periódicas; incorporación de guerras detalladas finalizadas |
| Recuperación histórica | Guerras normales y CWL | Cola de solicitudes, ventanas temporales, cobertura persistente, reintentos y presupuestos de API |

La API oficial se consulta normalmente mediante el proxy de RoyaleAPI. Para la recuperación CWL se dispone de una fuente de histórico (ClashKing), cuya disponibilidad y cobertura pueden variar. El histórico colectivo de Warlog no permite reconstruir ataques individuales que nunca se capturaron.

## Seguimiento y solicitudes

`control.clan_tracking` decide qué clanes son elegibles para las consultas periódicas.

| Estado | Significado |
|---|---|
| `CANDIDATE` | Clan conocido sin seguimiento efectivo recurrente |
| `ACTIVE` | Clan incluido en el seguimiento mientras esté vigente o sea manual |
| `SUSPENDED` | Seguimiento ordinario suspendido |

La configuración contempla 5 guerras en una ventana de 30 días, seguimiento ordinario de 60 días, seguimiento solicitado de al menos 30 días y altas manuales indefinidas. La planificación por clan es independiente del horario de los workflows; los errores temporales y las respuestas de inaccesibilidad aplazan nuevas consultas.

El formulario de ClanReport envía solicitudes a un Worker de activación separado por entorno. Cloudflare Turnstile protege el formulario y D1 conserva el buzón de moderación. La aprobación o el alta administrativa registra el seguimiento y las solicitudes de recuperación correspondientes en Databricks; recibir una solicitud no equivale a recuperar ni publicar datos inmediatamente.

`control.clan_war_recovery_requests` distingue las modalidades `warlog` y `cwl`. La recuperación automática utiliza por defecto una ventana de tres meses cerrados, ampliable mediante alta administrativa, y registra resultados como recuperado, parcial o no disponible. El consumidor CWL requiere habilitar su configuración específica. La información de contacto y comentarios del buzón no se publica en Gold.

## Persistencia e incrementalidad

| Zona | Responsabilidad |
|---|---|
| `landing` | Lotes NDJSON inmutables, manifiestos, capturas y contextos remotos |
| `bronze` | Datos originales; ingesta y auditoría de ficheros |
| `control` | Tracking, cola histórica, índice de exportación, ejecuciones y lotes |
| `staging / silver / gold` | Transformaciones de COC_Medallion |
| `serving` | Snapshots Parquet de Gold para COC_App |

Cada lote se almacena en `/Volumes/<catalog>/landing/raw_files/YYYY-MM/lote_NNN/`. Los manifiestos incluyen recuentos y hashes SHA-256. La tabla `control.exported_records` permite detectar nuevas versiones de registros sin releer todos los lotes; el índice se actualiza tras verificar Bronze.

Los lotes cerrados no se sobrescriben. Las guerras normales utilizan claves de negocio y hashes de contenido; CWL mantiene capturas acumulativas y deduplicación por grupo y war tag. La carga Bronze registra ficheros en `bronze.coc_load_files`.

## Orquestación y recuperación

El punto de entrada remoto es `scripts/orchestration/pipeline_steps.py`.

```mermaid
flowchart LR
    A["Prepare"] --> B["Extract"] --> C["Export"] --> D["Upload"] --> E["Bronze"] --> F["dbt"] --> G["Finalize"]
```

- Un UUID identifica el ciclo, y las tablas `control.pipeline_runs` y `control.pipeline_batches` conservan su avance.
- Los contextos y capturas remotos permiten reanudar etapas desde otro runner; se omiten los trabajos innecesarios cuando no hay datos nuevos.
- Se acotan los reintentos, se usan tokens de idempotencia para los jobs y se serializan escrituras del pipeline.
- La recuperación histórica tiene límites de ejecución y de solicitudes. Los ciclos caducados se distinguen de los pendientes; una ejecución que ya ha exportado datos requiere una reparación controlada, no una eliminación automática.

## Automatización y entornos

| Workflow | Responsabilidad |
|---|---|
| [pipeline.yml](.github/workflows/pipeline.yml) | Pipeline reutilizable |
| [warlog.yml](.github/workflows/warlog.yml) | Ingesta normal y recuperación posterior normal/CWL |
| [currentwar.yml](.github/workflows/currentwar.yml) | Captura de guerras detalladas |
| [cwl.yml](.github/workflows/cwl.yml) | Captura periódica CWL (días 1–15) |
| [warlog_historical.yml](.github/workflows/warlog_historical.yml) | Recuperación manual de meses cerrados |
| [register_clans.yml](.github/workflows/register_clans.yml) | Altas administrativas y recuperación |
| [maintenance.yml](.github/workflows/maintenance.yml) | Limpieza, migraciones y comprobaciones |
| [gold_retention.yml](.github/workflows/gold_retention.yml) | Política reutilizable de retención Gold |
| [ci.yml](.github/workflows/ci.yml) | Tests y validación de sintaxis |

Los cron de Warlog, Currentwar y CWL tienen una frecuencia de 12 horas según su ventana; la ejecución programada depende de `COC_SCHEDULE_ENABLED`. La recuperación programada y la retención Gold en PRO tienen controles de habilitación independientes.

| Entorno | Rama | Catálogo | Aplicación |
|---|---|---|---|
| DEV | `develop` | `dev_coc` | [dev](https://dev.clanreport.workers.dev) |
| PRO | `main` | `pro_coc` | [app](https://app.clanreport.workers.dev) |

Los Workers de activación son independientes de los Workers web y tienen sus propios recursos, secretos, orígenes permitidos y catálogos. No se deben compartir credenciales entre entornos.

## Estructura

```text
COC_ingesta/
├── .github/workflows/      # Orquestación y CI
├── scripts/
│   ├── common/             # API, configuración y almacenamiento
│   ├── extraction/         # Capturas de las fuentes
│   ├── export/             # NDJSON e incrementalidad
│   ├── batches/            # Lotes, validación y transferencia
│   ├── tracking/           # Seguimiento y solicitudes
│   ├── orchestration/      # Ejecución y recuperación
│   ├── maintenance/        # Retención y auditoría
│   └── legacy/             # Procedimientos históricos
├── worker/activation/      # Cloudflare Worker y migraciones D1
├── tests/
└── docs/
```

## Desarrollo

Python 3.12 es la versión empleada en CI.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
COC_REMOTE_STORAGE=false COC_REMOTE_EXPORT_INDEX=false \
  python -m unittest discover -s tests -v
python -m compileall -q scripts tests
node --test worker/activation/index.test.mjs
```

Para ejecutar contra DEV se necesita configurar la API (`COC_API_TOKEN`, `COC_API_BASE_URL`), el catálogo `COC_DATABRICKS_CATALOG=dev_coc`, el warehouse y los jobs Bronze/dbt, junto con la autenticación de Databricks. Los workflows usan secretos y variables de GitHub. Nunca se versionan tokens, capturas, datos exportados ni ficheros de entorno.

### Operaciones manuales

```bash
# Consultar clanes pendientes (solo lectura)
python -m scripts.tracking.gestionar_tracking --endpoint warlog --count-only

# Inspeccionar ciclos pendientes
python -m scripts.orchestration.recuperar_pipeline

# Inspeccionar candidatos a limpieza
python -m scripts.maintenance.cleanup_remote
```

Las operaciones con escritura requieren el catálogo correcto, revisión previa y ausencia de workflows concurrentes. Para recuperación histórica manual, usar **COC WARLOG histórico** con `dry_run=true` primero, un mes cerrado YYYY-MM y un límite de clanes. Para retención Gold, consultar el dry-run y preservar las versiones activas y de rollback: la política conserva tres snapshots válidos en DEV y cinco en PRO, además de referencias protegidas.

## Documentación técnica

- [Diseño de recuperación histórica](docs/activation-historical-recovery-design.md)
- [Recuperación CWL](docs/cwl-recovery.md)
- [Estado público de recuperación](docs/clan-recovery-view.md)
- [Configuración de activación DEV](docs/clanreport-dev-deployment.md)
- [Retención Gold](docs/gold-retention.md)
- [Inventario histórico](docs/historical_archive.md)

Los documentos de diseño pueden conservar referencias de fases anteriores; para ejecución utiliza los workflows y las ramas actuales.

## Limitaciones y evolución

La cobertura no representa a todos los clanes ni garantiza un histórico completo. Las guerras detalladas pueden perderse si su estado final no se consulta a tiempo; una falta de cobertura no debe interpretarse como ausencia de ataques. Las fuentes y servicios gratuitos tienen cuotas, y los cron pueden retrasarse.

La siguiente evolución se centra en calidad y observabilidad de datos, optimización de costes y llamadas API, recuperación histórica verificable y mayor eficiencia incremental.
