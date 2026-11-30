
# Clash of Clans — Data Ingestion Pipeline

Pipeline de extracción, gestión y carga de datos de Clash of Clans, orientado al análisis del rendimiento competitivo de clanes y jugadores.

El proyecto recopila información de Clan War Leagues (CWL) y guerras normales mediante la API de Clash of Clans, prepara lotes NDJSON y los transfiere a Databricks para su posterior transformación mediante dbt.

El modelado analítico, las transformaciones y los tests de calidad de datos se mantienen en el repositorio complementario [COC_Medallion](https://github.com/KaiTardor/COC_Medallion).

## 1. Objetivos

- Analizar el rendimiento de los clanes en CWL y guerras normales.
- Estudiar la contribución individual de los jugadores al rendimiento colectivo.
- Comparar resultados según el tipo de guerra, la división y el nivel de ayuntamiento.
- Mantener un histórico incremental de guerras, participantes y ataques.
- Monitorizar dinámicamente clanes según su actividad, accesibilidad e interés.
- Automatizar la extracción y transformación de datos, minimizando las peticiones redundantes.

## 2. Arquitectura

```mermaid
flowchart TD
    API[Clash of Clans API / RoyaleAPI]
    CWL[Extracción CWL]
    WL[Warlog]
    CW[Currentwar]
    LOCAL[Capturas locales JSON]
    EXPORT[Exportación NDJSON]
    BATCH[Validación y cierre de lotes]
    LANDING[Databricks Landing]
    BRONZE[Bronze]
    STAGING[Staging]
    SILVER[Silver]
    GOLD[Gold]
    CONTROL[Control - Clan Tracking]
    N8N[n8n - Orquestación prevista]
    BI[Consumo analítico - Streamlit previsto]

    API --> CWL
    API --> WL
    API --> CW

    CWL --> LOCAL
    WL --> LOCAL
    CW --> LOCAL

    LOCAL --> EXPORT
    EXPORT --> BATCH
    BATCH --> LANDING
    LANDING --> BRONZE
    BRONZE --> STAGING
    STAGING --> SILVER
    SILVER --> GOLD

    SILVER --> CONTROL
    CONTROL --> WL
    CONTROL --> CW

    N8N -.-> CWL
    N8N -.-> WL
    N8N -.-> CW

    GOLD -.-> BI
```

### Stack tecnológico

| Tecnología | Responsabilidad |
|---|---|
| Python | Extracción, validación y gestión de lotes |
| Clash of Clans API | Fuente de datos |
| RoyaleAPI | Proxy de acceso a la API |
| JSON / NDJSON | Persistencia local e intercambio de datos |
| Databricks | Plataforma de almacenamiento y procesamiento |
| Delta Lake | Persistencia de tablas e incrementalidad |
| Unity Catalog | Organización y gobierno de datos |
| PySpark | Ingesta en Bronze |
| dbt | Transformación, documentación y testing |
| SQL | Modelado analítico y control operacional |
| Docker | Entorno de ejecución |
| n8n | Orquestación de procesos |
| Git / GitHub | Control de versiones |
| unittest | Tests automatizados de Python |
| Streamlit | Aplicación analítica prevista |

## 3. Estructura del repositorio

```text
COC_ingesta/
├── data/                          # Datos locales, excluidos de Git
│   ├── cwl/
│   ├── wars/
│   ├── war_details/
│   ├── export/
│   └── .locks/
│
├── scripts/
│   ├── common/
│   │   ├── api.py
│   │   ├── clans.py
│   │   ├── config.py
│   │   ├── databricks.py
│   │   ├── files.py
│   │   └── wars.py
│   │
│   ├── extraction/
│   │   ├── cwl_collect.py
│   │   ├── buscar_guerras_normales.py
│   │   └── buscar_guerras_detalladas.py
│   │
│   ├── export/
│   │   ├── export_cwl.py
│   │   ├── exportar_warlog_incremental.py
│   │   └── exportar_guerras_detalladas.py
│   │
│   ├── batches/
│   │   ├── gestion_lotes.py
│   │   ├── publicar_lote.py
│   │   ├── ingestar_lote.py
│   │   └── recuperar_lotes.py
│   │
│   ├── tracking/
│   │   ├── gestionar_tracking.py
│   │   ├── actualizar_tracking.py
│   │   ├── sincronizar_tracking.py
│   │   └── activar_clan.py
│   │
│   └── legacy/
│       ├── exportar_guerras_normales.py
│       ├── exportar_cobertura_guerras_normales.py
│       └── semillas_altas_nov2026.py
│
├── infra/
│   └── n8n/
│       ├── compose.yml
│       └── Dockerfile
│
├── tests/
├── requirements.txt
├── .dockerignore
├── .gitignore
└── README.md
```

Los módulos de `common/` centralizan la configuración, las peticiones HTTP, la conexión con Databricks, la gestión de ficheros y las transformaciones compartidas.

Los scripts de `legacy/` se conservan para reproducir procesos históricos y no constituyen dependencias de los exportadores actuales.

## 4. Instalación y configuración

Los comandos deben ejecutarse desde la raíz del repositorio en Linux o WSL.

### 4.1. Entorno Python

```bash
python3 -m venv .venv

source .venv/bin/activate

python -m pip install -r requirements.txt
```

Dependencias directas:

| Paquete | Versión |
|---|---|
| databricks-sdk | 0.171.0 |
| python-dotenv | 1.2.4 |
| requests | 2.34.2 |

### 4.2. Directorios locales

```bash
mkdir -p data/{cwl,wars,war_details,export,.locks}
```

Las capturas originales, los lotes exportados y los ficheros de bloqueo no se versionan en Git.

Los lotes cerrados deben conservarse, ya que los exportadores incrementales los utilizan para identificar registros previamente exportados.

### 4.3. Variables de entorno

Crear `infra/n8n/.env` con las siguientes variables:

```dotenv
COC_API_TOKEN=YOUR_API_TOKEN
COC_API_BASE_URL=https://cocproxy.royaleapi.dev/v1

COC_DATABRICKS_CATALOG=dev_coc
COC_DATABRICKS_WAREHOUSE_ID=YOUR_WAREHOUSE_ID
```

Para utilizar directamente la API oficial, configurar la URL correspondiente y garantizar que la IP de origen esté autorizada.

La configuración se carga desde `scripts/common/config.py`.

Las credenciales no deben incorporarse al repositorio.

### 4.4. Autenticación de Databricks

Configurar un método de autenticación compatible con Databricks SDK. Para el entorno local actual se utiliza:

```text
~/.databrickscfg
```

La identidad configurada necesita permisos sobre el SQL Warehouse, los volúmenes de Landing y las tablas operacionales utilizadas.

Comprobar la conexión:

```bash
python -m scripts.tracking.gestionar_tracking \
    --endpoint warlog \
    --count-only
```

La infraestructura analítica debe haberse inicializado previamente desde `COC_Medallion`.

## 5. Fuentes de datos

| Fuente | Endpoint | Información recuperada |
|---|---|---|
| CWL | League group y league wars | Grupos, divisiones, rondas, alineaciones y ataques |
| Warlog | `/clans/{tag}/warlog` | Resultados colectivos e histórico de guerras |
| Currentwar | `/clans/{tag}/currentwar` | Estado, participantes y ataques de la guerra actual o recientemente finalizada |

El warlog no proporciona el detalle individual completo de los ataques. Para recuperarlo se realizan capturas periódicas de currentwar.

La disponibilidad de ambos endpoints se controla de forma independiente.

## 6. Extracción CWL

La captura CWL se organiza por temporada.

### Descubrimiento de grupos

```bash
MES=2026-11
CWL=data/cwl/cwl_nov2026_def
ANTERIOR=data/cwl/cwl_oct2026_def

python -m scripts.extraction.cwl_collect discover \
    --season "$MES" \
    --root "$CWL" \
    --previous "$ANTERIOR" \
    --search-pages 10 \
    --min-members 15 \
    --max-per-division 24
```

Los tags candidatos permiten descubrir grupos completos. Los grupos se deduplican y clasifican según su división.

El recolector dispone de mecanismos de reanudación, presupuesto de peticiones, semillas históricas y verificación de divisiones.

### Completar guerras pendientes

```bash
python -m scripts.extraction.cwl_collect extract \
    --season "$MES" \
    --root "$CWL" \
    --max-requests 6000 \
    --max-per-division 24
```

Las guerras finalizadas previamente almacenadas se reutilizan cuando corresponde.

### Consultar el estado de la captura

```bash
python -m scripts.extraction.cwl_collect status \
    --season "$MES" \
    --root "$CWL" \
    --max-per-division 24
```

### Exportar CWL

```bash
python -m scripts.export.export_cwl \
    --root "$CWL"
```

El exportador genera directamente un lote cerrado en:

```text
data/export/YYYY-MM/lote_NNN/
```

Contenido:

```text
groups.ndjson
wars.ndjson
manifest_ingesta.json
```

También permite indicar manualmente el identificador mediante `--batch`.

La exportación CWL es completa, no incremental por registro. Repetirla puede generar otro lote con observaciones ya conocidas, que deberán reconciliarse en las capas analíticas.

## 7. Seguimiento dinámico de clanes

La tabla operacional:

```text
dev_coc.control.clan_tracking
```

gestiona qué clanes deben consultarse y cuándo.

Se mantiene separada de las dimensiones analíticas y no se reconstruye mediante dbt.

### Estados

| Estado | Descripción |
|---|---|
| CANDIDATE | Clan conocido sin seguimiento recurrente |
| ACTIVE | Clan incluido en las extracciones programadas |
| SUSPENDED | Clan cuyo seguimiento ordinario está suspendido |

### Reglas iniciales

| Parámetro | Valor |
|---|---:|
| Actividad mínima para activación ordinaria | 5 guerras |
| Ventana de actividad | 30 días |
| Periodo de seguimiento ordinario | 60 días |
| Seguimiento solicitado por un usuario | Al menos 30 días |
| Seguimiento manual | Indefinido |

La activación ordinaria utiliza la actividad observada y el último estado conocido del warlog.

Los clanes con historial inaccesible no se incorporan inicialmente al seguimiento ordinario por actividad. Las solicitudes explícitas de seguimiento constituyen una excepción.

### Planificación de consultas

| Resultado | Warlog | Currentwar |
|---|---|---|
| Consulta correcta | 24 horas | 6 horas |
| HTTP 403 / 404 | 7 días | 7 días |
| Error temporal | 1 hora | 1 hora |

Para guerras en preparación o en curso, currentwar permite adelantar la próxima consulta hasta un momento próximo a su finalización.

Los parámetros se centralizan en `scripts/common/config.py`.

### Consultar clanes pendientes

```bash
python -m scripts.tracking.gestionar_tracking \
    --endpoint warlog \
    --count-only
```

```bash
python -m scripts.tracking.gestionar_tracking \
    --endpoint currentwar \
    --limit 10
```

### Activar un clan bajo demanda

Inspeccionar la operación:

```bash
python -m scripts.tracking.activar_clan \
    --tag '#TAG'
```

Aplicarla:

```bash
python -m scripts.tracking.activar_clan \
    --tag '#TAG' \
    --execute
```

Para seguimiento permanente:

```bash
python -m scripts.tracking.activar_clan \
    --tag '#TAG' \
    --manual \
    --execute
```

La activación registra el interés por el clan. No implica una consulta inmediata a la API ni garantiza que su historial sea accesible.

## 8. Extracción de guerras normales

### 8.1. Warlog

Extracción mediante seguimiento dinámico:

```bash
MES=2026-11
WARLOG="data/wars/tracking/$MES"

python -m scripts.extraction.buscar_guerras_normales \
    --tracking \
    --month "$MES" \
    --root "$WARLOG" \
    --max-clans 5
```

`--max-clans 0` permite consultar todos los clanes pendientes.

También se mantiene el modo histórico mediante `--groups`:

```bash
python -m scripts.extraction.buscar_guerras_normales \
    --groups data/export/2026-11/lote_001/groups.ndjson \
    --month "$MES" \
    --root data/wars/historical/"$MES" \
    --max-clans 5
```

El recolector distingue entre:

- Última captura reutilizable de cada clan.
- Último intento de consulta.
- Estado de accesibilidad del historial.

Si una actualización falla después de una consulta correcta, se conserva la captura anterior y se registra el nuevo fallo.

### 8.2. Guerras normales detalladas

```bash
DETAILS=data/war_details/tracking

python -m scripts.extraction.buscar_guerras_detalladas \
    --tracking \
    --month "$MES" \
    --root "$DETAILS" \
    --max-clans 5 \
    --delay 1
```

También admite la selección histórica mediante `--groups`.

Las capturas pueden encontrarse en los siguientes estados:

- preparation
- inWar
- warEnded

Se almacenan por temporada de finalización y por identificador de guerra.

Las capturas idénticas se deduplican mediante una huella SHA-256 del contenido.

Solo las guerras finalizadas se exportan al modelo analítico.

## 9. Exportación incremental

### Warlog y cobertura

```bash
python -m scripts.export.exportar_warlog_incremental \
    --root "$WARLOG" \
    --month "$MES"
```

Genera:

```text
guerras_normales.ndjson
normal_war_coverage.ndjson
manifest_ingesta.json
```

La deduplicación del warlog utiliza la combinación de identificador de guerra y tag del clan consultado.

Una guerra puede disponer de dos perspectivas distintas.

Las observaciones de cobertura se conservan independientemente de que existan nuevas guerras.

### Guerras detalladas

```bash
python -m scripts.export.exportar_guerras_detalladas \
    --root "$DETAILS" \
    --month "$MES"
```

Genera:

```text
normal_war_details.ndjson
manifest_ingesta.json
```

El exportador selecciona las capturas finalizadas, compara su contenido con los lotes cerrados existentes e identifica guerras nuevas o modificadas.

Las observaciones antiguas no deben reemplazar versiones más recientes.

Si no hay novedades, no se genera ningún lote.

## 10. Gestión de lotes

Los tres exportadores comparten un mecanismo de publicación:

1. Asignación del siguiente identificador disponible.
2. Escritura en un directorio temporal.
3. Validación de registros y temporada.
4. Cálculo de huellas SHA-256.
5. Generación del manifiesto.
6. Publicación del lote cerrado.

Ejemplo:

```text
data/export/2026-11/lote_901/
├── guerras_normales.ndjson
├── normal_war_coverage.ndjson
└── manifest_ingesta.json
```

Los lotes cerrados se consideran inmutables.

### Consultar el siguiente identificador

```bash
python -m scripts.batches.gestion_lotes \
    --month "$MES"
```

### Inspeccionar los lotes existentes

```bash
python -m scripts.batches.recuperar_lotes
```

### Recuperar y transferir lotes

```bash
python -m scripts.batches.recuperar_lotes \
    --month "$MES" \
    --execute
```

Este comando permite cerrar lotes históricos pendientes y transferirlos a Landing.

Los ficheros previamente transferidos se verifican para evitar subidas redundantes.

### Transferir un lote específico

```bash
BATCH=lote_901

python -m scripts.batches.ingestar_lote subir \
    "data/export/$MES/$BATCH" \
    "$MES" \
    "$BATCH" \
    normales
```

Tipos de lote admitidos:

| Tipo | Contenido |
|---|---|
| cwl | Grupos y guerras CWL |
| normales | Warlog y cobertura |
| normal_details | Guerras normales detalladas |

La transferencia no ejecuta automáticamente la ingesta Bronze ni las transformaciones de dbt.

## 11. Integración con Databricks

### Arquitectura Medallion

```text
dev_coc
├── landing
├── bronze
├── staging
├── silver
├── gold
└── control
```

| Esquema | Responsabilidad |
|---|---|
| landing | Recepción de lotes NDJSON |
| bronze | Observaciones originales y metadatos de carga |
| staging | Tipado, normalización y deduplicación |
| silver | Modelo relacional y entidades de negocio |
| gold | Dimensiones, hechos y data marts |
| control | Estado operacional del seguimiento |

### Tablas Bronze

| Fichero | Tabla |
|---|---|
| groups.ndjson | cwl_groups_raw |
| wars.ndjson | cwl_wars_raw |
| guerras_normales.ndjson | normal_wars_raw |
| normal_war_coverage.ndjson | normal_war_coverage_raw |
| normal_war_details.ndjson | normal_war_details_raw |

Los lotes se transfieren al volumen:

```text
/Volumes/dev_coc/landing/raw_files/YYYY-MM/lote_NNN/
```

El job `COC_DEV_BRONZE` realiza la ingesta mediante los parámetros:

```text
catalog: dev_coc
season: YYYY-MM
batch: lote_NNN
```

El registro `bronze.coc_load_files` conserva información sobre los ficheros procesados, su integridad, el número de registros y el estado de carga.

### Transformaciones dbt

Después de ingerir los lotes correspondientes, ejecutar desde `COC_Medallion` o su entorno dbt configurado:

```bash
dbt build --selector normal_wars_daily
```

Para CWL:

```bash
dbt build --selector cwl_monthly
```

Validaciones adicionales de reconciliación:

```bash
dbt test --select \
    silver_war_events_reconciliation \
    silver_war_participants_reconciliation \
    silver_cwl_roster_reconciliation
```

La capa Gold unifica las guerras CWL y normales para facilitar el análisis colectivo e individual.

## 12. Actualización del seguimiento

Una vez conservadas y procesadas las capturas, actualizar las fechas de consulta.

### Warlog

```bash
python -m scripts.tracking.actualizar_tracking \
    --endpoint warlog \
    --root "$WARLOG" \
    --execute
```

### Currentwar

```bash
python -m scripts.tracking.actualizar_tracking \
    --endpoint currentwar \
    --root "$DETAILS" \
    --execute
```

Las actualizaciones se realizan mediante MERGE, evitando que intentos antiguos sobrescriban observaciones más recientes.

### Sincronizar la población

```bash
python -m scripts.tracking.sincronizar_tracking
```

Aplicar las decisiones:

```bash
python -m scripts.tracking.sincronizar_tracking \
    --execute
```

Este proceso utiliza los datos disponibles en Silver para descubrir clanes, actualizar su actividad y gestionar su ciclo de vida.

## 13. Docker y n8n

El entorno Docker permite ejecutar los scripts utilizando las mismas dependencias que el entorno local.

Desde la raíz del proyecto:

```bash
cd infra/n8n

docker compose -p coc-n8n build

docker compose -p coc-n8n up -d
```

Interfaz de n8n:

```text
http://localhost:5678
```

El repositorio se monta en modo de solo lectura y el directorio de datos dispone de permisos de escritura.

Los workflows y la configuración de n8n se conservan en un volumen persistente.

No eliminar el volumen mediante `docker compose down -v` salvo que se quiera borrar deliberadamente la configuración.

### Ejecutar Python desde Docker

```bash
docker compose -p coc-n8n exec -T -w /data/coc n8n \
    python -m scripts.batches.recuperar_lotes
```

```bash
docker compose -p coc-n8n exec -T -w /data/coc n8n \
    python -m scripts.tracking.gestionar_tracking \
    --endpoint warlog \
    --count-only
```

La infraestructura Docker está disponible. Los workflows completos de orquestación de Databricks están pendientes de implementación.

## 14. Calidad, integridad e incrementalidad

El pipeline incorpora:

- Deduplicación de capturas.
- Identificadores deterministas de guerras.
- Comparación de contenido mediante SHA-256.
- Exportación incremental de guerras normales.
- Manifiestos de ingesta.
- Publicación de lotes mediante directorios temporales.
- Verificación de ficheros locales y remotos.
- Recuperación de lotes pendientes.
- Bloqueos de escritura mediante fcntl.
- MERGE incremental para el seguimiento operacional.
- Tests unitarios y de integración.

El bloqueo global de ingesta se almacena en `data/.locks/` para compartir su ubicación entre WSL y Docker.

La exclusión mutua depende del sistema de ficheros y del correcto uso del bloqueo por parte de los procesos participantes.

### Ejecutar los tests

Desde la raíz del repositorio:

```bash
python -m compileall -q scripts tests

python -m unittest discover -s tests -v
```

Desde Docker:

```bash
docker compose -p coc-n8n exec -T -w /data/coc n8n \
    python -m unittest discover -s tests -v
```

## 15. Limitaciones

- La población observada no constituye una muestra completa de todos los clanes de Clash of Clans.
- La accesibilidad del warlog y currentwar depende de las restricciones de la API.
- Un error HTTP 403 no implica necesariamente que el clan tenga un historial privado.
- La actividad de un clan se estima mediante las guerras observadas, no mediante su actividad real completa.
- Las guerras detalladas pueden perderse si su estado final no se captura antes de comenzar otra guerra.
- Las capturas históricas pueden contener información incompleta o inconsistencias procedentes de la fuente.
- El recolector CWL está sujeto al presupuesto de peticiones y a la disponibilidad temporal de los grupos.
- La recuperación de lotes locales y la transferencia a Landing no equivalen a una ejecución completa del pipeline.
- La orquestación automática y la recuperación integral ante interrupciones están pendientes.

## 16. Estado y evolución

### Implementado

- [x] Extracción de CWL.
- [x] Extracción de guerras normales.
- [x] Captura individual de participantes y ataques.
- [x] Arquitectura Medallion en Databricks.
- [x] Exportación incremental.
- [x] Gestión y cierre automático de lotes.
- [x] Transferencia idempotente a Landing.
- [x] Seguimiento dinámico de clanes.
- [x] Planificación independiente por endpoint.
- [x] Activación bajo demanda.
- [x] Sincronización de población desde Silver.
- [x] Entorno Docker.
- [x] Tests automatizados.

### Pendiente

- [ ] Gestión automática del cambio de temporada.
- [ ] Ejecución programática de jobs de Databricks.
- [ ] Recuperación integral del pipeline.
- [ ] Orquestación completa con n8n.
- [ ] Validación de seguimiento recurrente a mayor escala.
- [ ] Validación de suspensión y reactivación automática.
- [ ] Monitorización operacional.
- [ ] Entorno de producción y CI/CD.
- [ ] Aplicación analítica mediante Streamlit.
