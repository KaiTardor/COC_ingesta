# ClanReport DEV: solicitudes, moderación y publicación

Usa los checkouts existentes y actualiza sus ramas de revisión:
`COC_ingesta:feat/historical-recovery-activation`,
`COC_Medallion:feat/control-recovery-schema` y
`COC_App:feat/recovery-status-dev`. En cada checkout, `git pull --ff-only`
desde su rama correspondiente. Los pasos se aplican exclusivamente a DEV.

## Cloudflare

1. En la cuenta de DEV (plan gratuito), crea un widget Turnstile para el
   hostname `clanreport-web-dev.clanreport.workers.dev`. Guarda por separado
   su clave pública y su secreto. Configura un token de Cloudflare con
   permisos de edición de Workers/D1 en la cuenta DEV o autentica Wrangler
   con `npx wrangler login`.
2. Desde `COC_ingesta/worker/activation`:

   ```sh
   npx wrangler d1 list
   # Solo si aún no existe:
   npx wrangler d1 create clanreport-requests-dev
   # Copia el UUID DEV resultante en [[d1_databases]].database_id
   # de wrangler.toml.
   npx wrangler d1 migrations apply REQUESTS_DB --remote --config wrangler.toml
   npx wrangler secret put TURNSTILE_SECRET_KEY --config wrangler.toml
   openssl rand -hex 32 | npx wrangler secret put IP_HASH_SECRET --config wrangler.toml
   npx wrangler deploy --config wrangler.toml
   ```

   Los secretos existentes del Worker son `COC_ACTIVATION_TOKEN`,
   `COC_API_TOKEN`, `DATABRICKS_HOST`, `DATABRICKS_TOKEN` y
   `COC_DATABRICKS_WAREHOUSE_ID`. El principal de Databricks del **Worker**
   necesita ejecutar SQL y escribir en las dos tablas de control DEV.
   `PUBLIC_SITE_ORIGIN` debe ser exactamente
   `https://clanreport-web-dev.clanreport.workers.dev`, sin `/` al final.
   Si se creó el buzón con el antiguo `schema.sql`, la primera migración
   conserva las filas y la segunda agrega los campos de moderación.
3. En el environment `cloudflare-dev` de **COC_App**, configura estas
   variables públicas (no secretos), por ejemplo:

   ```sh
   gh variable set VITE_CLANREQUEST_URL --repo KaiTardor/COC_App \
     --env cloudflare-dev --body 'https://coc-activation-dev.clanreport.workers.dev/request'
   gh variable set VITE_TURNSTILE_SITE_KEY --repo KaiTardor/COC_App \
     --env cloudflare-dev --body "$DEV_TURNSTILE_SITE_KEY"
   ```

   La URL de Wrangler debe coincidir con la ruta pública permitida por
   el workflow y por la auditoría de assets DEV. En **Settings →
   Environments → cloudflare-dev → Deployment branches and tags**, añade
   la rama exacta `feat/recovery-status-dev`. Mantén los revisores
   obligatorios y las otras restricciones: GitHub rechazó el intento
   de `validate` antes de asignar el runner porque la rama aún no estaba
   permitida. Los secretos de publicación para Cloudflare y las
   credenciales Databricks de solo lectura de archivos siguen siendo
   los del environment existente.

## Moderación sin panel

Carga `COC_ACTIVATION_TOKEN` en la sesión administrativa desde el gestor
de secretos. No imprimas el token ni compartas el resultado del listado,
que puede contener datos privados.

```sh
worker=https://coc-activation-dev.clanreport.workers.dev
curl -fsS "$worker/admin/requests?status=received&offset=0" \
  -H "Authorization: Bearer $COC_ACTIVATION_TOKEN"

# Sustituye REQUEST_ID por el UUID que devuelve el listado.
curl -fsS "$worker/activate" -H "Authorization: Bearer $COC_ACTIVATION_TOKEN" \
  -H 'Content-Type: application/json' -d '{"request_id":"REQUEST_ID"}'
curl -fsS "$worker/admin/requests" -H "Authorization: Bearer $COC_ACTIVATION_TOKEN" \
  -H 'Content-Type: application/json' -d '{"request_id":"REQUEST_ID"}'
```

La segunda llamada **aprueba** y la tercera **rechaza**; son alternativas.
El cuerpo administrativo anterior `{"clan_tag":"#…"}` sigue disponible en
`/activate`. El listado acepta `status=received|approved|rejected` y páginas
de 50 con `offset`. Un `503` al aprobar requiere repetir la misma aprobación.
Se conserva la fecha de decisión y se reintentan los MERGE idempotentes;
una aprobación iniciada no se puede rechazar desde el endpoint, porque el
primer MERGE podría haber quedado confirmado. Un `409` durante otra
aprobación significa que hay que esperar su resultado o al vencimiento
del bloqueo de cinco minutos. Este bloqueo no consume la cola Delta ni
procesa otros clanes.

**Retención:** D1 conserva una solicitud pendiente como máximo 30 días
salvo que su aprobación esté en vuelo. Al resolverla borra el contacto y
comentario, y elimina el registro resuelto tras 30 días. También borra
texto de pendientes de más de 30 días. La IP no se guarda en claro:
solo se usa un HMAC para 10 altas por hora. La tarea horaria borra el HMAC
en la primera ejecución posterior a que cumpla una hora (normalmente
entre una y dos horas de antigüedad). La eliminación es de las tablas
activas; Cloudflare aplica su propia ventana de recuperación de copias.
No registres cuerpos, contactos ni IP en otros sistemas. Usa D1 Free y
Turnstile Free; si se supera una cuota, revisa el tráfico antes de
habilitar una opción de pago.

## Snapshot y prueba de extremo a extremo

1. Confirma la DDL de control DEV de COC_Medallion. Publica primero un
   snapshot DEV inicial con las nuevas tablas (pasos 4–5) para poder
   probar el formulario. Los snapshots previos de 13 tablas siguen
   siendo válidos para descarga y rollback.
2. Abre el formulario del perfil o del pie de página, resuelve Turnstile
   y envía la solicitud. Comprueba en el listado autenticado que está
   pendiente y que no cambió `clan_tracking`. Apruébala una vez y
   reintenta la misma aprobación: solo debe haber una fila en Delta
   por clan. Para probar recuperación de **datos**, elige un clan DEV
   con CWL, sin guerras normales en Gold y con al menos una guerra
   normal válida en la ventana. En la comprobación DEV de solo lectura,
   `#2000CJVGG` tenía CWL, cero guerras normales en Gold y **32 perspectivas
   elegibles** en septiembre–noviembre de 2026 (11, 11 y 10). Comprueba de
   nuevo antes de usarlo, porque el warlog y el Gold cambian.
   `#20020JV2G` solo es útil para probar
   un warlog público sin datos elegibles si la inspección devuelve
   cero perspectivas; no sirve por sí solo para el caso de éxito.
3. Dispara la ingesta DEV desde la rama de revisión:

   ```sh
   gh workflow run warlog.yml --repo KaiTardor/COC_ingesta \
     --ref feat/historical-recovery-activation -f environment=DEV
   ```

   Guarda el ID del ciclo de recuperación. Comprueba que la ingesta
   ordinaria se ejecutó primero, y que el ciclo histórico terminó
   `COMPLETED/SUCCESS` con lotes en `DBT_BUILT` si exportó novedades.
   Consulta la fila de la solicitud en Delta y las guerras del clan
   en `dev_coc.gold.fct_war_results` (join con `dev_coc.gold.dim_clan`
   por `id_clan`, filtro `war_type = 'normal'` y por mes).
4. En el **job existente de snapshots DEV**, fija el código de
   COC_Medallion a `feat/control-recovery-schema`. Después de la
   finalización de la ingesta, ejecuta como primer task del job la
   instrucción dbt `dbt build --select tag:dev_clan_status` con el
   perfil Databricks existente que escribe en `dev_coc`. Haz depender
   de ese task el notebook `notebooks/export_gold.ipynb`, con
   `catalog=dev_coc` explícito. Así cada ejecución refresca las dos
   proyecciones sin otro job ni un export manual. El notebook debe
   generar un manifiesto con 15 tablas, incluidas las dos de estado,
   con sus versiones, hashes y Parquet en el mismo directorio
   `/Volumes/dev_coc/serving/snapshots/<id>/`.
5. Valida el snapshot fijado antes de publicar:

   ```sh
   gh workflow run web-publication-dev.yml --repo KaiTardor/COC_App \
     --ref feat/recovery-status-dev -f environment=dev \
     -f source="$DEV_SNAPSHOT_ID" -f operation=validate
   ```

   Una vez verde y con aprobación del entorno DEV, repite con
   `-f operation=publish`. Comprueba en el sitio el ID del snapshot,
   el estado y las guerras nuevas en el mismo periodo. Una fila
   `recovered` sin guerras normales de ese clan y ventana en el
   snapshot produce «No hay guerras normales publicadas para este
   periodo». La publicación de Cloudflare consume solo los Parquet
   descargados; su principal no necesita acceso a SQL o D1.

## Retención de snapshots Gold

`maintenance.yml` admite `policy=gold`. Su modo manual predeterminado
es dry-run; conserva tres snapshots válidos en DEV o cinco en PRO,
más `latest.json`, el publicado y el de la versión anterior de Cloudflare.
El informe identifica snapshots incompletos sin borrarlos. La limpieza de
capturas y contextos sigue siendo una política distinta.

La comprobación usa el job dbt/export existente del entorno, identificado
por `COC_DATABRICKS_DBT_JOB_ID`. En el entorno GitHub `DEV`, configura
`COC_GOLD_CLOUDFLARE_ACCOUNT_ID` y `COC_GOLD_CLOUDFLARE_READ_TOKEN` (secreto
con permiso de lectura de Workers para comprobar versiones y despliegues).
Las nuevas versiones publicadas incluyen su ID Gold en la anotación del
Worker. Para versiones anteriores, la variable
`COC_GOLD_LEGACY_WORKER_SNAPSHOTS` es un mapa JSON de `Worker version ID`
a `snapshot ID`, obtenido del registro de publicación verificado de ese
entorno. Una versión desconocida bloquea la eliminación.

```sh
gh workflow run maintenance.yml --repo KaiTardor/COC_ingesta \
  --ref feat/historical-recovery-activation \
  -f environment=DEV -f policy=gold
```

Para una ejecución controlada, añade `-f execute=true` y
`-f expected_gold_candidate=<id1>,<id2>` al mismo comando; admite uno o
varios IDs separados por comas. La lista debe seguir coincidiendo
exactamente con los candidatos del dry-run. Para usar
el cron semanal existente, incorpora el cambio a la rama predeterminada
y, tras la validación DEV, autoriza esa rama en el entorno GitHub `DEV`
y activa `COC_GOLD_RETENTION_WEEKLY_ENABLED=true`. Ese cron solo puede borrar Gold de DEV; el borrado
manual de Gold en PRO tiene además su propio gate
`COC_GOLD_RETENTION_PRO_ENABLED`.
