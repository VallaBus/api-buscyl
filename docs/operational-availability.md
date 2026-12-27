# Disponibilidad del productor

El volumen LINE_DATA_MOUNT conserva líneas, agregados y el ledger de origen. Antes de migrarlo, hacer una copia consistente con el escritor detenido y verificar SHA de los ZIP y sus manifiestos. Restaurar en otro volumen y validar readiness antes de cambiar el montaje. No borrar el volumen anterior ni regenerar desde origen para comprobarlo. La imagen no incluye la semilla.

Compose reinicia el proceso si termina. El healthcheck consulta /v1/health y solo mide el proceso. El supervisor inicia el planificador tras escuchar HTTP si LINE_UPDATES_ENABLED=true, limita reintentos y conserva el ledger y los bloqueos del planificador. La disponibilidad de datos no provoca reinicios del contenedor.

GET /v1/ready verifica localmente el agregado y su cobertura en Europe/Madrid. Devuelve 200 si cubre hoy, incluso si se conserva una generación tras un fallo. Devuelve 503 si está deshabilitado, falta, es inválido o queda fuera de cobertura. /gtfs/aggregate/status informa del estado local. Una cobertura futura se marca not_yet_valid y también devuelve 503 en readiness, sin RT agregado. El ZIP verificado sigue disponible como histórico con HTTP 200 y X-Aggregate-Status: expired, además de X-Aggregate-Date-From/To y X-Generation-Id. No se sirve RT actual para una generación caducada. Un ZIP ausente, corrupto o incompatible devuelve 503. La primera consulta verifica SHA localmente; las siguientes reutilizan los bytes verificados mientras no cambie la identidad del archivo.

Las cuotas ORIGIN_DAILY_MAX_REQUESTS, ORIGIN_STATIC_DAILY_MAX_REQUESTS, ORIGIN_REALTIME_DAILY_MAX_REQUESTS y el intervalo ORIGIN_MIN_INTERVAL_MS se configuran explícitamente en el entorno local. Vacío utiliza los límites conservadores predeterminados; cero bloquea el presupuesto correspondiente. La reutilización entre fechas queda deshabilitada por defecto. Para habilitarla se requieren también LINE_CROSS_DATE_MAX_AGE_SECONDS, LINE_CROSS_DATE_LIST_CACHE_MAX_AGE_SECONDS y LINE_CROSS_DATE_MAX_LEAD_DAYS. No habilitar el planificador o RT como parte de una comprobación de salud. La red y el acceso al origen se configuran fuera de este procedimiento.

AGGREGATE_MAX_ZIP_BYTES limita la memoria de cada ZIP antes de abrirlo para lectura completa. El valor predeterminado es 268435456 bytes (256 MiB), con máximo de 1 GiB. Un valor vacío o inválido rechaza el agregado. Se conserva una copia verificada en memoria y pueden coexistir hasta dos verificaciones; dimensionar memoria para esos picos.

Compose usa init para recoger procesos huérfanos. El planificador y sus descendientes se ejecutan en un grupo POSIX. Tras una caída se termina el grupo y se espera su desaparición antes de reiniciar. Si no se puede confirmar el cierre, el supervisor queda bloqueado. En ejecución directa en contenedor usar un init que recoja procesos huérfanos.

## Desbloquear el acceso al origen

Un 401 o 403 del origen bloquea todas las consultas, también tras reiniciar (`accessBlocked: true` en /v1/gtfs/status). Antes de desbloquear, compruebe la causa y que el acceso sigue autorizado. Después, con el servicio detenido:

```sh
docker compose stop transit
docker compose run --rm transit node feeds/unblock-origin.mjs
docker compose start transit
```

El comando solo quita el bloqueo: conserva las consultas gastadas, los límites y las pausas. Se niega a actuar si el servicio sigue en marcha o si el registro no es válido por completo. No borre el ledger para desbloquear.
