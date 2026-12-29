# Disponibilidad del productor

El volumen LINE_DATA_MOUNT conserva líneas, agregados y el ledger de origen. Antes de migrarlo, hacer una copia consistente con el escritor detenido y verificar SHA de los ZIP y sus manifiestos. Restaurar en otro volumen y validar readiness antes de cambiar el montaje. No borrar el volumen anterior ni regenerar desde origen para comprobarlo. La imagen no incluye la semilla.

Compose reinicia el proceso si termina. El healthcheck consulta /v1/health y solo mide el proceso. El supervisor inicia el planificador tras escuchar HTTP si LINE_UPDATES_ENABLED=true, limita reintentos y conserva el ledger y los bloqueos del planificador. La disponibilidad de datos no provoca reinicios del contenedor.

GET /v1/ready verifica localmente el agregado y su cobertura en Europe/Madrid. Devuelve 200 si cubre hoy, incluso si se conserva una generación tras un fallo. Devuelve 503 si está deshabilitado, falta, es inválido o queda fuera de cobertura. /gtfs/aggregate/status informa del estado local. Una cobertura futura se marca not_yet_valid y también devuelve 503 en readiness, sin RT agregado. El ZIP verificado sigue disponible como histórico con HTTP 200 y X-Aggregate-Status: expired, además de X-Aggregate-Date-From/To y X-Generation-Id. No se sirve RT actual para una generación caducada. Un ZIP ausente, corrupto o incompatible devuelve 503. La primera consulta verifica SHA localmente; las siguientes reutilizan los bytes verificados mientras no cambie la identidad del archivo.

Las cuotas ORIGIN_DAILY_MAX_REQUESTS, ORIGIN_STATIC_DAILY_MAX_REQUESTS, ORIGIN_REALTIME_DAILY_MAX_REQUESTS y el intervalo ORIGIN_MIN_INTERVAL_MS se configuran explícitamente en el entorno local. Vacío utiliza los límites conservadores predeterminados; cero bloquea el presupuesto correspondiente. La reutilización entre fechas queda deshabilitada por defecto. Para habilitarla se requieren también LINE_CROSS_DATE_MAX_AGE_SECONDS, LINE_CROSS_DATE_LIST_CACHE_MAX_AGE_SECONDS y LINE_CROSS_DATE_MAX_LEAD_DAYS. No habilitar el planificador o RT como parte de una comprobación de salud. La red y el acceso al origen se configuran fuera de este procedimiento.

AGGREGATE_MAX_ZIP_BYTES limita la memoria de cada ZIP antes de abrirlo para lectura completa. El valor predeterminado es 268435456 bytes (256 MiB), con máximo de 1 GiB. Un valor vacío o inválido rechaza el agregado. Se conserva una copia verificada en memoria y pueden coexistir hasta dos verificaciones; dimensionar memoria para esos picos.

Compose usa init para recoger procesos huérfanos. El planificador y sus descendientes se ejecutan en un grupo POSIX. Tras una caída se termina el grupo y se espera su desaparición antes de reiniciar. Si no se puede confirmar el cierre, el supervisor queda bloqueado. En ejecución directa en contenedor usar un init que recoja procesos huérfanos.

## Desbloquear el acceso al origen

Por defecto, un 401 o 403 del origen bloquea todas las consultas, también tras reiniciar (`accessBlocked: true` en /v1/gtfs/status). Antes de desbloquear, compruebe la causa y que el acceso sigue autorizado. Después, con el servicio detenido:

```sh
docker compose stop transit
docker compose run --rm transit node feeds/unblock-origin.mjs
docker compose start transit
```

El comando solo quita los bloqueos de acceso: conserva las consultas gastadas, los límites, las pausas y el último intento automático. Se niega a actuar si el servicio sigue en marcha o si el registro no es válido por completo. No borre el ledger para desbloquear.

### Recuperación acotada opcional de consultas dinámicas

Habilitar `ORIGIN_ACCESS_RECOVERY_ENABLED=true` solo si el operador de datos permite este tipo de comprobación puntual de acceso ya autorizado. Requiere `ORIGIN_LIMIT_MODE=rate`, `ORIGIN_MAX_CONCURRENT=1` y `LINE_AGGREGATE_RT_MODE=demand`. Está desactivada por defecto. Un 401 en una lectura GET pública sin desafío de autenticación puede dar lugar a una pausa de una hora por defecto (`ORIGIN_ACCESS_RECOVERY_COOLDOWN_SECONDS=3600`), configurable entre 300 y 3600 segundos. El valor se registra al producirse el bloqueo; los reinicios o cambios de configuración no alteran una pausa ya registrada. No se programará ninguna consulta por esa pausa: solo la siguiente solicitud ordinaria de estimaciones para una parada puede gastar un único intento, con la misma identidad, origen HTTPS y ruta de acceso, dentro de los límites existentes. Si el 401 fue de estimaciones, la comprobación requiere la misma solicitud ordinaria. El acceso rechazado a datos estáticos no se prueba mediante otro endpoint. Una respuesta 403, un desafío de autenticación o un bloqueo antiguo requieren revisión del operador.

Solo una respuesta 200 con estimaciones válidas permite reanudar las consultas dinámicas normales de estimaciones y posiciones tras 15 segundos de estabilización. Si el primer rechazo fue estático, este permanece bloqueado hasta la revisión explícita del operador; el GTFS publicado no cambia. Si la comprobación vuelve a fallar, devuelve datos inválidos o no puede completarse, se mantiene el bloqueo. Como máximo se reserva un intento en 24 horas, también si se interrumpe el proceso antes de la respuesta. El ledger, las cuotas y las restricciones de la ventana estática nunca se reinician para esta comprobación.

`/v1/ready` y `/v1/gtfs/status` incluyen `budget.access` y `originBudget.access` respectivamente, con `state`, `probeEligible`, `staticBlocked`, `realtimeAllowed` (cuando procede) y `retryAt`. La lectura de estado no solicita datos al origen. `authorization_review_required` y `static_authorization_review_required` requieren atención del operador; `authorization_cooldown` indica una posible comprobación futura, no un temporizador que genere tráfico. En recuperación RT parcial se conserva `blocked:true` en el ledger para que una versión anterior falle cerrada; la autorización RT resulta de `access.realtimeAllowed`. No modifique ni borre el ledger para abrir acceso. La disponibilidad del GTFS retenido se informa por separado.
