# Clash of Clans — Data Ingestion Pipeline

Pipeline de ingeniería de datos orientado al análisis del rendimiento
competitivo de clanes y jugadores de Clash of Clans.

El sistema automatiza la extracción, persistencia, validación e ingesta
de datos mediante Python, GitHub Actions y Databricks, utilizando una
arquitectura Medallion y transformaciones gestionadas con dbt.

El modelado analítico se mantiene en el repositorio complementario
[COC_Medallion](https://github.com/KaiTardor/COC_Medallion).

## 1. Objetivos

- Analizar el rendimiento de clanes en CWL y guerras normales.
- Estudiar la contribución individual de los jugadores.
- Comparar resultados según división, modalidad y nivel de ayuntamiento.
- Mantener un histórico incremental de guerras, participantes y ataques.
- Monitorizar dinámicamente clanes según actividad y accesibilidad.
- Automatizar el procesamiento sin depender de infraestructura local.
- Garantizar la integridad y recuperación de las ingestas.

## 2. Arquitectura

```mermaid
flowchart TD
    API[Clash of Clans API / RoyaleAPI]
    GHA[GitHub Actions]
    CWL[Extracción CWL]
    WL[Warlog]
    CW[Currentwar]
    CAP[Capturas temporales]
    EXP[Exportación y cierre de lotes]
    VOL[Unity Catalog Volumes]
    IDX[Índice de exportación]
    CTRL[Control operacional]
    TRACK[Clan Tracking]
    BRONZE[Bronze - PySpark]
    STG[Staging - dbt]
    SILVER[Silver - dbt]
    GOLD[Gold - dbt]
    SERVING[Serving Layer - Previsto]
    APP[Streamlit - Previsto]

    GHA --> CWL
    GHA --> WL
    GHA --> CW

    API --> CWL
    API --> WL
    API --> CW

    CWL --> CAP
    WL --> CAP
    CW --> CAP

    CAP --> EXP
    IDX --> EXP
    EXP --> VOL
    VOL --> BRONZE
    BRONZE --> IDX
    BRONZE --> STG
    STG --> SILVER
    SILVER --> GOLD

    SILVER --> TRACK
    TRACK --> WL
    TRACK --> CW

    GHA <--> CTRL
    CAP -.-> VOL

    GOLD -.-> SERVING
    SERVING -.-> APP
```

GitHub Actions proporciona entornos de ejecución temporales.
Los archivos necesarios para recuperar un ciclo se almacenan
remotamente en Databricks.

El ordenador de desarrollo no necesita permanecer encendido
durante la ejecución del pipeline.

## 3. Stack tecnológico

| Tecnología | Responsabilidad |
|---|---|
| Python | Extracción, validación e ingesta |
| RoyaleAPI | Proxy de acceso a Clash of Clans |
| JSON / NDJSON | Formatos de intercambio |
| GitHub Actions | Orquestación e integración continua |
| Databricks | Plataforma de datos |
| Unity Catalog | Organización y gobierno |
| Delta Lake | Persistencia de tablas |
| PySpark | Ingesta Bronze |
| dbt | Transformación, documentación y testing |
| SQL | Modelado y control operacional |
| unittest | Validación automatizada de Python |
| Streamlit | Aplicación analítica prevista |

## 4. Estructura del repositorio

```text
COC_ingesta/
├── .github/
│   └── workflows/
│       ├── pipeline.yml
│       ├── warlog.yml
│       ├── currentwar.yml
│       ├── cwl.yml
│       ├── maintenance.yml
│       └── ci.yml
├── scripts/
│   ├── common/
│   ├── extraction/
│   ├── export/
│   ├── batches/
│   ├── tracking/
│   ├── orchestration/
│   ├── maintenance/
│   └── legacy/
├── tests/
├── docs/
├── data/                 # Directorio temporal excluido de Git
├── requirements.txt
├── .gitignore
└── README.md
```

### Responsabilidades de los módulos

| Módulo | Responsabilidad |
|---|---|
| common | Configuración, API, almacenamiento y utilidades |
| extraction | Recolección de datos originales |
| export | Deduplicación y preparación de NDJSON |
| batches | Validación, publicación y transferencia |
| tracking | Seguimiento dinámico de clanes |
| orchestration | Ejecución y recuperación del pipeline |
| maintenance | Retención, auditoría y archivado |
| legacy | Reproducción de procedimientos históricos |

## 5. Fuentes de datos

| Flujo | Información |
|---|---|
| CWL | Grupos, divisiones, guerras, rondas y ataques |
| Warlog | Historial de resultados de guerras normales |
| Currentwar | Estado, alineaciones y ataques de guerras actuales |

Warlog proporciona resultados colectivos, pero no contiene
todos los detalles individuales de los ataques.

Currentwar complementa esta información mediante consultas
periódicas de las guerras actuales o recientemente finalizadas.

Las guerras detalladas se incorporan al modelo analítico
cuando alcanzan el estado warEnded.

## 6. Almacenamiento y arquitectura Medallion

```text
dev_coc
├── landing
│   ├── raw_files
│   ├── captures
│   ├── run_contexts
│   └── historical_archive
├── bronze
├── staging
├── silver
├── gold
└── control
```

### Landing

Conserva los lotes NDJSON, sus manifiestos y los archivos
necesarios para recuperar las ejecuciones.

Los lotes cerrados se almacenan en:

```text
/Volumes/dev_coc/landing/raw_files/YYYY-MM/lote_NNN/
```

Los manifiestos incluyen los hashes SHA-256 y el número de
registros esperado de cada fichero.

### Bronze

| Fichero | Tabla |
|---|---|
| groups.ndjson | cwl_groups_raw |
| wars.ndjson | cwl_wars_raw |
| guerras_normales.ndjson | normal_wars_raw |
| normal_war_coverage.ndjson | normal_war_coverage_raw |
| normal_war_details.ndjson | normal_war_details_raw |

La tabla bronze.coc_load_files registra las cargas,
sus hashes, recuentos y estados.

### Staging, Silver y Gold

- Staging: tipado, normalización y deduplicación.
- Silver: entidades y relaciones de negocio.
- Gold: dimensiones, hechos y agregados analíticos.

Las transformaciones se mantienen en COC_Medallion.

## 7. Incrementalidad e idempotencia

La exportación de guerras normales utiliza claves de negocio
y hashes de contenido.

| Registro | Identificación |
|---|---|
| Guerra normal | Guerra y clan consultado |
| Guerra detallada | Identificador de guerra |
| Cobertura | Clan y fecha de consulta |
| Grupo CWL | Identificador del grupo |
| Guerra CWL | War tag |

La tabla control.exported_records permite consultar las
versiones históricas sin recorrer los lotes almacenados.

El índice incremental de guerras normales se actualiza
después de verificar la carga en Bronze.

CWL mantiene capturas acumulativas por temporada y genera
exportaciones completas cuando detecta cambios relevantes.

Los lotes cerrados son inmutables y se comprueba su
integridad antes de incorporarlos al procesamiento.

## 8. Seguimiento dinámico de clanes

La tabla control.clan_tracking determina qué clanes deben
consultarse y cuándo.

| Estado | Descripción |
|---|---|
| CANDIDATE | Clan conocido sin seguimiento recurrente |
| ACTIVE | Clan incluido en las consultas periódicas |
| SUSPENDED | Clan cuyo seguimiento ordinario está suspendido |

### Reglas iniciales

| Parámetro | Valor |
|---|---:|
| Actividad mínima | 5 guerras |
| Ventana de actividad | 30 días |
| Periodo de seguimiento ordinario | 60 días |
| Seguimiento solicitado | Al menos 30 días |
| Seguimiento manual | Indefinido |

### Intervalos de consulta

| Resultado | Warlog | Currentwar |
|---|---|---|
| Correcto | 24 horas | 12 horas |
| HTTP 403 / 404 | 7 días | 7 días |
| Error temporal | 1 hora | 1 hora |

Currentwar puede adelantar la próxima consulta según la
fecha de finalización de la guerra.

La programación del workflow y la frecuencia de consulta
de cada clan constituyen mecanismos independientes.

## 9. Orquestación y recuperación

El punto de entrada para GitHub Actions es:

```text
scripts/orchestration/pipeline_steps.py
```

Cada ciclo dispone de un UUID persistente.

| Etapa | Responsabilidad |
|---|---|
| Prepare | Crear o recuperar un ciclo |
| Extract | Consultar la API y persistir las capturas |
| Export | Generar y registrar lotes |
| Upload | Transferir los archivos a Landing |
| Bronze | Ejecutar la ingesta y actualizar el índice |
| dbt | Ejecutar transformaciones y tests |
| Finalize | Actualizar tracking y cerrar el ciclo |

### Máquina de estados

```mermaid
flowchart LR
    A[STARTED] --> B[EXTRACTED]
    B --> C[EXPORTED]
    C --> D[BRONZE_LOADED]
    D --> E[DBT_BUILT]
    E --> F[COMPLETED]
```

El estado se conserva en:

- control.pipeline_runs
- control.pipeline_batches

Los contextos y snapshots remotos permiten continuar
una ejecución desde otro runner.

El pipeline utiliza reintentos HTTP acotados, tokens de
idempotencia para los jobs y validaciones de las
transiciones operacionales.

Las etapas completadas no necesitan repetirse durante
una recuperación ordinaria.

Si no existen lotes nuevos, el pipeline omite los jobs
de procesamiento que no sean necesarios.

## 10. GitHub Actions

| Workflow | Responsabilidad | Frecuencia prevista |
|---|---|---|
| pipeline.yml | Orquestación reutilizable | Bajo demanda |
| warlog.yml | Históricos de guerras normales | Cada 12 horas |
| warlog_historical.yml | Recuperación de guerras normales de meses cerrados | Bajo demanda |
| currentwar.yml | Guerras detalladas | Cada 12 horas |
| cwl.yml | Capturas CWL | Cada 12 horas, días 1-15 |
| maintenance.yml | Retención de snapshots | Semanal |
| ci.yml | Tests de Python | Cambios de código y PR |

Los workflows de ingesta comparten un grupo de
concurrencia para serializar las escrituras.

La recuperación histórica de `warlog.yml` corre después de la ingesta
ordinaria: manual en DEV o PRO y, en PRO, también desde el cron si
`COC_RECOVERY_SCHEDULE_ENABLED=true`. Cada lote procesa hasta
`COC_RECOVERY_MAX_CLANS` (50 por defecto), con un presupuesto global de
`COC_RECOVERY_MAX_REQUESTS` (3000 por defecto) y los límites de reintentos
de cada solicitud. Las solicitudes que no llegan a consultarse conservan
sus intentos.

Las ejecuciones programadas pueden sufrir retrasos.
La recuperación operacional permite continuar un ciclo
pendiente en ejecuciones posteriores.

La activación definitiva de los cron está pendiente
de incorporar los workflows a la rama por defecto.

### Recuperar un mes histórico de guerras normales

En **Actions → COC WARLOG histórico → Run workflow**, selecciona el entorno
que contiene los clanes en seguimiento. Indica el primer mes cerrado en
formato `YYYY-MM`. El último mes es opcional e inclusivo. Deja `dry_run`
activado para ver qué devuelve la API y qué perspectivas serían nuevas o
actualizables según el índice de lotes. La bitácora muestra por clan la
fecha más antigua recuperada y las consultas fallidas. El informe cuenta
perspectivas de clan, por lo que ambos lados de una misma guerra pueden
aparecer por separado.

Usa `max_clans=25` para la primera prueba o `0` para todos los clanes
con seguimiento efectivo. Para publicar, repite el workflow con
`dry_run=false`. Se reutilizan las etapas de carga y deduplicación del
pipeline y no se modifica la planificación de las siguientes consultas.
Si Databricks publica el snapshot de ClanReport desde un job aparte,
ejecuta o espera ese job después de la carga.

La API solo devuelve la parte del registro que conserva para cada clan.
Si el historial no llega al inicio del mes, la cobertura queda sin
confirmar. Este flujo recupera resultados colectivos de guerras
normales. Los ataques, las alineaciones y la CWL histórica requieren
capturas existentes.

## 11. Configuración de desarrollo

### Entorno Python

```bash
python3 -m venv .venv

source .venv/bin/activate

python -m pip install -r requirements.txt
```

### Variables de entorno

Crear un fichero .env en la raíz del proyecto:

```dotenv
COC_API_TOKEN=YOUR_API_TOKEN
COC_API_BASE_URL=https://cocproxy.royaleapi.dev/v1

COC_DATABRICKS_CATALOG=dev_coc
COC_DATABRICKS_WAREHOUSE_ID=YOUR_WAREHOUSE_ID
COC_DATABRICKS_BRONZE_JOB_ID=YOUR_BRONZE_JOB_ID
COC_DATABRICKS_DBT_JOB_ID=YOUR_DBT_JOB_ID

COC_REMOTE_STORAGE=true
COC_REMOTE_EXPORT_INDEX=true
```

La autenticación de Databricks puede configurarse mediante
el SDK y un perfil local en ~/.databrickscfg.

Las credenciales y los datos temporales están excluidos
del control de versiones.

### GitHub Secrets

Las ejecuciones cloud requieren:

- COC_API_TOKEN
- DATABRICKS_HOST
- DATABRICKS_TOKEN
- COC_DATABRICKS_WAREHOUSE_ID
- COC_DATABRICKS_BRONZE_JOB_ID
- COC_DATABRICKS_DBT_JOB_ID

No deben publicarse credenciales en el repositorio.

## 12. Operaciones manuales

### Inspeccionar clanes pendientes

```bash
python -m scripts.tracking.gestionar_tracking \
    --endpoint warlog \
    --count-only
```

### Activar un clan

```bash
python -m scripts.tracking.activar_clan \
    --tag '#TAG' \
    --execute
```

### Inspeccionar ciclos pendientes

```bash
python -m scripts.orchestration.recuperar_pipeline
```

### Preparar un ciclo remoto

```bash
python -m scripts.orchestration.pipeline_steps \
    --step prepare \
    --flow warlog \
    --max-clans 5
```

El comando devuelve un JSON con el identificador del
ciclo y su estado operacional.

### Ejecutar una etapa

```bash
python -m scripts.orchestration.pipeline_steps \
    --step extract \
    --run-id RUN_ID
```

Las etapas deben respetar el orden de la máquina
de estados.

No se deben realizar escrituras manuales simultáneamente
con los workflows de GitHub Actions.

Las utilidades históricas de ejecución local se conservan,
pero el modo remoto ordinario utiliza pipeline_steps.py.

## 13. Mantenimiento

La política de retención distingue los archivos originales
de las copias temporales utilizadas para recuperación.

| Archivo | Retención prevista |
|---|---|
| Lotes originales de Landing | Permanente |
| Capturas de ciclos completados | 7 días |
| Snapshots temporales de lotes | 7 días |
| Contextos completados | 30 días |
| Archivos de ciclos pendientes | Hasta su recuperación |
| Último snapshot CWL por temporada | Conservar |
| Semillas CWL | Permanente |
| Archivo histórico | Permanente |

### Inspeccionar candidatos a limpieza

```bash
python -m scripts.maintenance.cleanup_remote
```

### Aplicar la limpieza

```bash
python -m scripts.maintenance.cleanup_remote --execute
```

La limpieza automática requiere validar previamente
las referencias protegidas de las temporadas CWL.

Los históricos locales de la migración se encuentran en:

```text
/Volumes/dev_coc/landing/historical_archive/
```

Consultar [el inventario histórico](docs/historical_archive.md).

## 14. Calidad y validaciones

El proyecto incorpora:

- Identificadores deterministas de guerras.
- Deduplicación mediante hashes.
- Validación de manifiestos.
- Verificación de integridad local y remota.
- Exportación incremental.
- Control de versiones de registros.
- Recuperación entre runners.
- Tests de Python.
- Tests de calidad y reconciliación mediante dbt.

### Ejecutar los tests

```bash
COC_REMOTE_STORAGE=false \
COC_REMOTE_EXPORT_INDEX=false \
python -m unittest discover -s tests -v
```

### Validar sintaxis

```bash
python -m compileall -q scripts tests
```

## 15. Limitaciones

- La población observada no representa todos los clanes.
- La disponibilidad de las fuentes depende de la API.
- Las guerras detalladas pueden perderse si su estado final
  no se consulta antes del inicio de otra guerra.
- Las plataformas gratuitas están sujetas a cuotas y
  restricciones de disponibilidad.
- GitHub Actions no garantiza la puntualidad de los cron.
- CWL utiliza snapshots acumulativos y exportaciones completas.
- La concurrencia de GitHub Actions no protege frente a
  escritores externos.
- Una interrupción durante la extracción, antes de persistir
  el snapshot, puede requerir repetir consultas.
- La capa de consumo todavía está pendiente de desarrollo.

## 16. Estado del proyecto

### Implementado

- [x] Extracción de CWL y guerras normales.
- [x] Captura detallada de participantes y ataques.
- [x] Arquitectura Medallion en Databricks.
- [x] Exportación incremental de guerras normales.
- [x] Gestión y validación de lotes.
- [x] Índice remoto de exportaciones.
- [x] Seguimiento dinámico de clanes.
- [x] Ejecución de jobs Bronze y dbt.
- [x] Recuperación operacional.
- [x] Persistencia remota de contextos y capturas.
- [x] Ejecuciones desde GitHub Actions.
- [x] Traspaso de ciclos entre runners independientes.
- [x] Archivado de capturas históricas.
- [x] Integración continua de Python.

### Pendiente

- [ ] Activación de ingestas programadas.
- [ ] Validación acumulativa de CWL.
- [ ] Activación definitiva de la política de retención.
- [ ] Validación recurrente a mayor escala.
- [ ] Exportación incremental de CWL por registro.
- [ ] Separación de desarrollo y producción.
- [ ] CI/CD de despliegue.
- [ ] Capa de servicio de datos.
- [ ] Aplicación analítica con Streamlit.
