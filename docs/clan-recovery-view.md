# Estado de seguimiento y recuperación en ClanReport

El estado operativo permanece en las tablas `control` de Databricks.
El job de snapshots DEV refresca dos proyecciones Gold acotadas
(`clan_tracking_status` y `clan_recovery_status`) después de finalizar la
ingesta, y las incluye en el mismo snapshot inmutable que las guerras.

COC_App compila las vistas públicas `clan-tracking` y `clan-recovery`
desde los Parquet descargados. Si el snapshot no contiene guerras
normales del clan en la ventana, no muestra éxito de recuperación.
Un snapshot previo sin estas tablas sigue funcionando.

La ventana de recuperación automática (`COC_RECOVERY_LOOKBACK_MONTHS`,
por defecto 3 meses cerrados) es independiente de la extensión del
histórico publicado. Los contactos y comentarios permanecen en el buzón
administrativo de D1. No van a Databricks, a Gold ni a Cloudflare Static
Assets.

Consulta [el procedimiento DEV](clanreport-dev-deployment.md) para el
orden y la configuración de los jobs. No hay un export manual en el
workflow de publicación ni se necesitan permisos SQL para su principal.
