# Retención de snapshots Gold

`maintenance.yml` incluye `policy=gold` como política independiente de la
limpieza de capturas y contextos. El modo manual es dry-run salvo que se pase
`execute=true`. En DEV conserva los tres últimos snapshots válidos; en PRO,
cinco. Siempre protege `latest.json`, la versión publicada y la versión de
rollback de Cloudflare. Los snapshots incompletos o en exportación no se
borran.

El job comprueba el catálogo, el job dbt/export, los manifiestos y los hashes de
cada tabla antes de proponer candidatos. Las versiones nuevas de Cloudflare
llevan la anotación `gold=<snapshot-id>`. Las versiones anteriores se mapean
con el JSON de `COC_GOLD_LEGACY_WORKER_SNAPSHOTS`; una versión desconocida
bloquea la eliminación.

## Requisitos del entorno GitHub `DEV`

- Variable `COC_GOLD_CLOUDFLARE_ACCOUNT_ID`.
- Secreto `COC_GOLD_CLOUDFLARE_READ_TOKEN` con permiso de solo lectura de
  Workers Scripts.
- Variables `COC_DATABRICKS_CATALOG` y `COC_DATABRICKS_DBT_JOB_ID`, y el mapa
  `COC_GOLD_LEGACY_WORKER_SNAPSHOTS` cuando haya versiones sin anotación.

## Uso manual

```sh
gh workflow run maintenance.yml --repo KaiTardor/COC_ingesta \
  --ref maintenance/gold-main \
  -f environment=DEV -f policy=gold
```

Para una ejecución controlada y tras revisar el dry-run:

```sh
gh workflow run maintenance.yml --repo KaiTardor/COC_ingesta \
  --ref maintenance/gold-main \
  -f environment=DEV -f policy=gold -f execute=true \
  -f expected_gold_candidate='20261206T175618Z-49a848df,20261216T215650Z-83124ce0'
```

`expected_gold_candidate` admite uno o varios IDs separados por comas. La lista
debe coincidir exactamente con los candidatos del dry-run; si cambia el
inventario o alguna referencia, la eliminación se cancela.

## Cron semanal y PRO

El cron `45 6 * * 0` ejecuta dos jobs de Gold: `gold` en `DEV` (si
`COC_GOLD_RETENTION_WEEKLY_ENABLED=true`) y `gold-pro` en `PRO` (si
`COC_GOLD_RETENTION_PRO_ENABLED=true`). El de PRO se omite sin fallar mientras
su variable no esté activada. Ambos usan `.github/workflows/gold_retention.yml`
con la misma lógica y sus propias variables de entorno, y no cambian los
horarios de ingesta. El dry-run manual en PRO no requiere aprobación; aplicar
borrados en PRO (`execute=true`) exige `COC_GOLD_RETENTION_PRO_ENABLED=true`.

Configuración del entorno `PRO` para habilitarla más adelante:
`COC_GOLD_CLOUDFLARE_ACCOUNT_ID`, el secreto `COC_GOLD_CLOUDFLARE_READ_TOKEN`,
`COC_GOLD_LEGACY_WORKER_SNAPSHOTS` y, por último,
`COC_GOLD_RETENTION_PRO_ENABLED=true`.
