# Recuperación histórica de CWL

La recuperación CWL reutiliza la cola de recuperación, el pipeline CWL y los
modelos Bronze/Silver/Gold existentes. No crea tablas, workflows ni modelos CWL
nuevos.

## Cola por modalidad

`control.clan_war_recovery_requests` tiene una fila por `clan_tag` y `kind`:

- `warlog`: guerras normales (`request_id` `chw-<TAG>`).
- `cwl`: temporadas CWL (`request_id` `ccwl-<TAG>`).

La migración es idempotente y no recrea la tabla:

```bash
# COC Maintenance → policy=migration, execute=true, environment=DEV
python -m scripts.maintenance.migrate_recovery_kind           # plan
python -m scripts.maintenance.migrate_recovery_kind --execute # aplicar
```

Las filas antiguas se marcan como `warlog`. No hay backfill de clanes activos:
solo se registra CWL para una activación aprobada o un alta administrativa.

## Activación

- Una solicitud pública aprobada registra ambas modalidades en el worker
  (`worker/activation`), con un único formulario en COC_App.
- Alta administrativa: `register_clans` acepta `recovery=both|normal|cwl`;
  `cwl` no modifica el seguimiento del clan.
- `COC_CWL_RECOVERY_ENABLED` (worker y CLI) debe ser `true` para registrar CWL.
  Debe permanecer en `false` en PRO hasta que todos los consumidores de la cola
  estén desplegados.

## Captura y cobertura

- Fuente: ClashKing (`/v2/cwl/{tag}/seasons` y `/v2/cwl/{tag}/group?season=YYYY-MM`).
  El grupo devuelve los objetos de guerra completos; solo se consideran
  definitivas las guerras `warEnded`.
- La captura escribe el mismo layout que la ingesta oficial (`manifest.json`,
  `guerras_index.json`, `league_group.json`, `guerras/<TAG>.json`).
  `group_id = sha256(season + ':' + tags ordenados)[:20]` y `war_tag` coinciden
  con la ingesta oficial, por lo que ambas fuentes deduplican por las mismas
  claves.
- Antes de consultar una temporada se comprueba la cobertura en
  `bronze.cwl_wars_raw` (guerras finalizadas con miembros de ambos lados).
  Una temporada se da por recuperada solo si las guerras previstas están
  cargadas, nunca por aparecer en el listado de temporadas.
- HTTP 404 = histórico no disponible en el proveedor (`unavailable`, terminal).
  HTTP 403/429/5xx = fallo temporal con reintento; no se usan mecanismos de
  evasión. El cliente usa User-Agent identificable y backoff.

## Ejecución

El workflow `warlog.yml` ejecuta la recuperación normal y después la CWL en un
run separado (mismo presupuesto y límites, prioridad de la ingesta ordinaria).
La ventana por defecto son los tres meses cerrados y puede ampliarse con
`months_from/months_to` en la solicitud.
