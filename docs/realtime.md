# Tiempo real y correspondencia

## Tiempo real bajo demanda

El modo predeterminado para una selección de líneas publicada es `LINE_AGGREGATE_RT_MODE=demand`. No hay sondeo periódico. Una aplicación informa de una necesidad real de parada o mapa mediante `POST /v1/realtime/interest`, con JSON y los identificadores del GTFS estático publicado. Las consultas agregadas GET, comprobaciones de salud e importaciones programadas no deben generar señales de interés.

- Predicciones: `{"version":1,"kind":"stop-predictions","routeId":"UUID-LINEA","stopIds":["UUID-PARADA"]}` (1–8 paradas de esa línea).
- Posiciones: `{"version":1,"kind":"vehicle-positions","routeId":"UUID-LINEA"}`; `shapeIds` opcional (1–8 variantes de esa línea). No se consulta ETA al solicitar posiciones ni GPS al solicitar ETA.
- `staticSha256` opcional en ambas solicitudes: SHA-256 esperado del ZIP importado. Un desacuerdo devuelve 409 sin consultas nuevas.
- HTTP 200 con estado `fresh` o `unavailable`, 202 con `pending`; la respuesta no espera al origen. Puede incluir datos frescos parciales; contiene `generationId`, `staticSha256`, `coverage` (cobertura desconocida y claves solicitadas, pendientes, disponibles e indisponibles), y `predictions` o `positions` según el tipo. Las posiciones llevan `routeId`, `shapeId`, `vehicleId`, coordenadas, `receivedAt` y `ageSeconds`; ninguna expedición ni fecha de medición inventada. No se incluyen observaciones caducadas.
- Cada parada se deduplica por su identificador de origen, incluso al consultarla para varias líneas. Una petición a caché vigente no consulta el origen. Las variantes GPS solicitadas se agrupan en lotes de hasta 16. Un resultado vacío se conserva el mismo TTL; no demuestra que no haya servicio.
- Ajustes predeterminados: TTL60 s, edad máxima90 s, caducidad de cola20 s, espera tras fallo30 s, hasta128 claves pendientes, presupuesto global y concurrencia compartidos. Al vencer el TTL **no** se refresca automáticamente: solo tras otra petición explícita. Si se agota el presupuesto o hay un bloqueo/cooldown, no se reintenta automáticamente.
- Las lecturas de `/v1/gtfs/aggregate/vehicle-positions` y `…/stop-predictions`, y GTFS-RT por línea, devuelven únicamente observaciones materializadas vigentes. Sin demanda ni datos, devuelven 503. `trip-updates` no afirma asociaciones desconocidas. La extensión JSON de predicciones no es GTFS-RT y no asigna viajes.
- Desactivar todo RT con `LINE_AGGREGATE_RT_ENABLED=false`; posiciones o predicciones con sus indicadores individuales. El endpoint de interés es para un entorno privado; **nunca exponga el servicio públicamente sin control de acceso**. Opcionalmente configure `LINE_RT_DEMAND_TOKEN` como secreto Bearer del llamante, fuera del repositorio. La configuración de red y autorización es responsabilidad del operador.
- Quien consume los GTFS debe enviar interés solo al haber una consulta real del usuario, no al importar GTFS-RT periódicamente, al precargar todas las paradas ni en procesos de fondo. Las lecturas puras de caché no consultan el origen.

## Modo periódico (opt-in)

Las siguientes explicaciones de muestreo e inferencia describen el modo opcional `LINE_AGGREGATE_RT_MODE=periodic`. No se aplican al modo bajo demanda.

Las posiciones se publican sin asociarlas a una expedición cuando no existe evidencia de esa relación. El endpoint de posiciones consulta el lote de rutas y comparte la caché por ruta. No consulta estimaciones por parada. La hora de recepción no se presenta como hora GPS.

Los datos de estimación se consultan por parada y se reutilizan mediante caché compartida. `/gtfs/lines/{UUID}/diagnostics` muestra el estado de cada parada, las estimaciones recibidas, candidatos, motivos de descarte y umbrales. Una respuesta vacía de TripUpdates indica que no se han publicado asociaciones verificadas. No acredita cobertura.

El identificador operativo no se convierte en un identificador de expedición teórica. La igualdad textual tampoco demuestra una identidad común. Los candidatos se calculan con al menos dos paradas distintas y una separación temporal mínima de 60 segundos. Se aplican límites de diferencia, dispersión y margen frente al segundo candidato. Los parámetros son `LINE_MATCH_MIN_STOPS`, `LINE_MATCH_MIN_SPAN_SECONDS`, `LINE_MAX_DELAY_SECONDS`, `LINE_MAX_SPREAD_SECONDS` y `LINE_MATCH_MARGIN_SECONDS`. Los candidatos ambiguos y las observaciones contradictorias se descartan.

La configuración pública no requiere ni admite mapas manuales de identificadores. La inferencia se mantiene en sombra por defecto. Se consideran días de servicio adyacentes para viajes próximos a medianoche. En el modo predeterminado, las posiciones no reciben enlaces inferidos a viajes.

La [especificación GTFS Realtime](https://gtfs.org/documentation/realtime/reference/) permite omitir trip_id para viajes programados únicamente cuando route_id, direction_id, start_time y start_date identifican un viaje único. El GTFS generado no contiene direction_id y las estimaciones no aportan esa identidad completa. No se usa un descriptor incompleto para eludir la correspondencia.

## Inferencia conservadora

`LINE_INFERENCE_MODE` admite `shadow` (predeterminado), `disabled` y `publish`. El último habilita explícitamente la publicación de asociaciones inferidas que superen los controles. No acredita su identidad. En los modos `disabled` y `shadow`, las posiciones se mantienen sin asociación inferida a viajes. Solo la activación explícita de `publish` permite enlazar una posición con un viaje si la asociación se confirma en sombra y se reconcilia con observaciones GPS recientes y compatibles. De forma predeterminada no se publica esta inferencia; su cobertura y precisión no están certificadas.

La inferencia reutiliza los horarios y la geometría del estático. Exige un candidato temporal único, margen frente a alternativas, dos paradas distintas con distancias válidas, posición próxima a la geometría, concordancia entre distancias y exclusividad de vehículo y viaje. Se abstiene en cruces de fecha de servicio. Requiere dos rondas con observaciones cambiantes separadas al menos 15 segundos, recibidas dentro de 90 segundos y con un desfase máximo de 30 segundos. Las horas de recepción no son horas GPS. Los límites se configuran con `LINE_INFERENCE_MAX_SCORE_SECONDS`, `LINE_INFERENCE_MAX_SPREAD_SECONDS`, `LINE_INFERENCE_MIN_MARGIN_SECONDS`, `LINE_INFERENCE_MAX_DISTANCE_ERROR_METRES`, `LINE_INFERENCE_MIN_ROUND_SECONDS` y `LINE_INFERENCE_MAX_SKEW_MS`. La antigüedad máxima utiliza `LINE_REALTIME_MAX_AGE_MS`. Dos rondas distintas de datos no garantizan independencia estadística. Los diagnósticos incluyen puntuación y motivos de abstención.

## Evaluación sin conexión

`node feeds/replay-inference.mjs SNAPSHOT_ROOT ROUNDS_JSON` evalúa capturas locales. El segundo archivo es una lista cronológica de rondas con `lineId`, `serviceDate`, `capturedAt`, `estimates`, `positions` y `positionReceivedAt`. Las fechas de recepción deben ser reales. El directorio contiene `{lineId}/current/{serviceDate}.json`. Los datos sensibles deben permanecer fuera del repositorio.

El informe cuenta grupos, ambigüedades, abstenciones y confirmaciones. Para cada confirmación compara paradas posteriores no utilizadas inicialmente con el viaje elegido y sus alternativas. La elegibilidad para revisión requiere al menos 600 grupos resueltos, siete fechas, tres trayectos, 90 % de resolución y cero discrepancias con límite binomial superior unilateral del 95 % inferior o igual a 0,5 %. No habilita publicación automáticamente. Las observaciones pueden estar correlacionadas y compartir errores. Este indicador mide coherencia, no precisión de identidad. Antes de activar la publicación deben evaluarse cobertura, sesgos y estabilidad por línea y sentido, y contrastarse con evidencia independiente cuando exista.

La [simulación de la inferencia](inference-simulation.md) compara reglas con datos sintéticos de verdad conocida.

## Validación limitada

Una validación en sombra compara candidatos con una correspondencia independiente y registra aciertos, errores, abstenciones y antigüedad. Debe incluir sentidos, paradas repetidas, fechas de servicio y cruces de medianoche. Sin verdad de referencia no se puede estimar precisión de asociación.

Para una comprobación autorizada posterior, seleccionar como máximo dos líneas y seis paradas por línea. Tomar tres rondas separadas aproximadamente 45 segundos, dentro de la ventana de frescura del algoritmo. El máximo previsto es 36 consultas de estimaciones y seis lotes de posiciones antes de deduplicación. Usar horarios estáticos locales. Detenerse ante 401, 403 o 429 y respetar las condiciones de acceso. Las consultas compartidas por parada reducen duplicados entre líneas cuando las paradas coinciden. No se presume que el origen devuelva todas las líneas o todas las estimaciones.

## Carga de consultas

La inferencia consulta por defecto como máximo cuatro paradas por variante con servicio previsto y 36 por línea, dentro de una ventana de 20 minutos anteriores y posteriores. `LINE_RT_MAX_STOPS_PER_ROUTE`, `LINE_RT_MAX_STOPS_TOTAL`, `LINE_RT_LOOKAHEAD_SECONDS` y `LINE_RT_LOOKBEHIND_SECONDS` configuran los límites. Se reutilizan paradas compartidas y muestras recientes. Las posiciones se solicitan por lotes de variantes activas, independientemente de las estimaciones. Las consultas de ETA directa por parada no dependen del muestreo. Las paradas no muestreadas no implican ausencia de estimaciones ni cobertura completa.

### Predicciones independientes por parada (extensión opcional, no GTFS)

Con el tiempo real agregado, `LINE_AGGREGATE_TU_ENABLED=true` y `LINE_AGGREGATE_PREDICTIONS_ENABLED=true`, `GET /v1/gtfs/aggregate/stop-predictions` devuelve un JSON con `version: 1`, `generationId`, `coverage` y `predictions`. Cada predicción contiene:

- `routeId` y `stopId` del GTFS estático.
- `predictionId`, un identificador opaco del origen (variante y expedición operativa; no es un trip ID de GTFS).
- `arrivalTime` y `receivedAt` (ISO, en UTC) y `ageSeconds`.
- `shapeId`, opcional: la variante exacta del origen.
- `destination`, cuando existe: el destino estático validado en el que coinciden todas las fechas de servicio consideradas para esa variante y parada.

Ni `shapeId` ni `destination` identifican un viaje. Solo se incluyen observaciones que el origen marca como reales, con línea y parada estáticas conocidas y recepción reciente; las llegadas pasadas se eliminan. Una predicción no identifica una expedición programada ni un vehículo GPS concreto.

La caché la alimenta el mismo recolector acotado de TripUpdates; una lectura nunca pide más datos al origen. La cobertura es por muestreo: la ausencia de datos no demuestra que no haya servicio. Si no hay ninguna muestra reciente de línea, se devuelve 503. Los TripUpdates estándar siguen siendo conservadores.

Para agrupar las consultas GPS del agregado, `LINE_AGGREGATE_VP_BATCH_VARIANTS=true` planifica las variantes activas de todo el agregado publicado antes de pedirlas. Agrupa hasta 16 variantes activas en cada petición de posiciones, que comparte caché, con un máximo de cuatro peticiones secuenciales por ciclo y un intervalo mínimo de 30 segundos. No se piden variantes sin servicio programado activo. Por encima de 64 variantes activas, el recolector falla de forma cerrada; si falla un lote, sus líneas se omiten en lugar de presentarse como vacías. Está activado por defecto cuando hay una selección de líneas. Los presupuestos de estimaciones de TripUpdates y de predicciones por parada no cambian.

### Observaciones de parada en caché con ámbito exacto y consulta auxiliar opcional

El endpoint privado de demanda (versión 1) admite un único `shapeIds` opcional en las solicitudes de ETA para limitarlas a esa variante GTFS exacta. Una solicitud con ámbito debe usar paradas atendidas por la variante; si no hay servicio activo, no se envía ninguna consulta. Las solicitudes de ETA y GPS sin ámbito conservan su comportamiento original.

Para consultar solo observaciones ya materializadas, envíe `cacheOnly:true` con `kind:"stop-predictions"`, el `staticSha256` exacto, una variante en `shapeIds` y entre uno y ocho `stopIds`. La generación publicada y la pertenencia de las paradas a la variante se validan localmente. Esta lectura no encola, no refresca, no vuelve a materializar datos de otros contextos, no altera los contadores de demanda y no reserva consultas al origen. La autorización HTTP y el límite de peticiones habituales se siguen aplicando.

Si el ámbito es válido, la respuesta es HTTP 200 aunque no haya caché, y contiene `observations` por parada solicitada, con `stopId`, `shapeId` y `status` exactos y, si hubo una recepción correcta, `receivedAt`. Estados posibles:

- `fresh`: hay predicciones reales y vigentes para ese ámbito exacto.
- `fetched_no_eta`: una recepción correcta y vigente demuestra que no hay ETA real para esa variante exacta. No equivale a una ausencia en caché, un fallo, una respuesta caducada o mal formada, una estimación real filtrada o vencida, ni una recepción vacía anterior superada por un refresco posterior fallido o pendiente.
- `pending`: ese contexto exacto ya tiene un refresco en curso.
- `inactive`: no hay servicio elegible para esa variante y parada.
- `unavailable`: no hay prueba válida; se indica el motivo (por ejemplo `cache_miss`, `cache_expired`, `source_error`, `source_invalid`, `eta_unusable_or_expired` o un motivo de presupuesto o pausa del origen).

Las solicitudes ordinarias con ámbito también incluyen estas observaciones. Los consumidores no deben interpretar el campo genérico `availableStopIds` como prueba de `fetched_no_eta`. Un cambio de generación o una caché en memoria vacía o reiniciada no pueden fabricar una prueba de respuesta vacía.

### Posiciones de vehículos en caché con ámbito exacto

`kind:"vehicle-positions"` admite `cacheOnly:true` con el `staticSha256` exacto y exactamente una entrada en `shapeIds`, conocida para la línea solicitada. Es una lectura de datos materializados: no admite interés, no usa la cola, no refresca, no llama al origen y no altera los contadores de demanda. La autorización HTTP y el límite de peticiones habituales se siguen aplicando.

Tras verificar el ámbito, la respuesta es HTTP 200 e incluye `cacheOnly:true`, `status` (`fresh`, `pending` o `unavailable`), la cobertura exacta de la variante y `positions`. Las filas conservan su `receivedAt` original y un `ageSeconds` creciente, con un máximo de 90 segundos de antigüedad. Una recepción exacta materializada correctamente, aunque sea una respuesta realmente vacía, incluye en el nivel superior el `receivedAt` de esa variante, no el de la recepción más antigua de una caché o lote mixtos.

- Una variante omitida en la respuesta no equivale a una respuesta vacía correcta.
- Una observación mal formada, contradictoria, caducada, fallida o inactiva no puede presentarse como recepción vacía vigente.
- Un trabajo exacto en curso indica `pending` y conserva la recepción anterior si sigue siendo válida; una lectura nunca inicia ni reintenta el trabajo.
- No se vuelven a materializar datos de otras líneas ni se incluyen trip IDs u horas de medición inferidas.
- Un SHA estático incorrecto devuelve 409, y se rechaza un ámbito de línea o variante no válido.

El comportamiento de las respuestas GPS ordinarias no cambia; las solicitudes válidas de una sola variante con SHA exacto pueden incluir además el mismo `receivedAt` fiable. Los consumidores no deben tratar una lista de posiciones vacía del formato anterior como prueba, por sí sola, de una observación con ámbito correcta.

Una posición con ámbito exacto puede seguir disponible durante un refresco pendiente o un fallo temporal claramente identificado de transporte, tasa o cola, pero solo hasta los 90 segundos de su recepción **original**. No es una lectura nueva: `status` es `pending` o `unavailable`, `coverage.retained:true`, `coverage.retainedReason` indica el motivo (`pending`, `network`, `http`, `budget` o `queue`) y se devuelven sin cambios el `receivedAt` y las posiciones originales. La solicitud normal de una sola variante exacta puede mostrar esta misma marca; las respuestas anteriores de línea completa conservan su significado. No se añaden refrescos ni reintentos.

Una respuesta vigente y correcta que incluye la variante vacía de forma explícita borra las posiciones anteriores. Nunca sirven como prueba conservada una variante omitida, una respuesta mal formada o contradictoria, una denegación de acceso, un fallo desconocido, una recepción repetida contradictoria, una generación estática distinta o una recepción caducada; un fallo temporal posterior no puede recuperar la evidencia así invalidada. Las posiciones conservadas no crean ni renuevan evidencia de viajes enlazados.

Un llamante privado puede marcar expresamente con `admissionClass:"auxiliary"` una solicitud ordinaria con SHA exacto, una sola variante y una sola parada. No es un endpoint nuevo ni una forma de eludir el presupuesto. En el modo diario, el registro físico permite **como máximo 50** consultas de estimaciones de este tipo por día de servicio en Madrid, incluidas en los límites de tiempo real y total, no añadidas a ellos. El modo opcional por tasa usa en su lugar el depósito auxiliar acotado y la reserva para la demanda directa que se describen más abajo.

Está desactivado por defecto: el operador debe configurar `ORIGIN_AUXILIARY_DAILY_MAX_REQUESTS` (0–50). El registro persistente reserva y cuenta antes de cada transporte físico, incluidos los fallos; los aciertos de caché y las solicitudes agrupadas no consumen reservas nuevas. Los diagnósticos de presupuesto de `/ready` y `/gtfs/status` añaden `auxiliary:{limit,count,remaining}` sin cambiar los totales y límites existentes. La API no elige por su cuenta paradas anteriores ni reintenta en segundo plano; el consumidor autorizado elige como máximo una parada anterior relevante.

### GTFS-RT experimental solo con viajes enlazados, bajo demanda

`LINE_DEMAND_LINK_MODE=disabled` (predeterminado) no ejecuta el proceso de correspondencia. `shadow` evalúa, sin nuevas llamadas al origen, estimaciones reales y posiciones vigentes ya solicitadas: deben coincidir la cohorte estática exacta, la variante, la fecha, una parada reservada para el contraste, dos rondas recibidas de forma independiente y los umbrales de movimiento y recepción. Las API independientes de ETA y de posiciones por línea no cambian. `publish` es experimental y no debe activarse sin enlaces positivos reales verificados de forma independiente y sin revisar los falsos positivos. Las pruebas sintéticas solo comprueban el mecanismo.

Los endpoints privados `/v1/gtfs/aggregate/linked-trip-updates` y `/v1/gtfs/aggregate/linked-vehicle-positions` devuelven un protobuf `FULL_DATASET` que solo contiene identidades certificadas de viaje y fecha, o un conjunto vacío en los modos `disabled` y `shadow` o cuando no queda ninguna prueba vigente. Una lectura GET no consulta el origen. Si está configurado, se exige el token privado de demanda; no exponga estos feeds sin un acceso privado. Los datos de vehículos no inventan horas de medición. El endpoint existente de posiciones por línea no es adecuado como feed enlazado para un planificador de rutas. Un viajero que consulta una sola parada no aporta las observaciones independientes de varias paradas que hacen falta para identificar un viaje: lo esperable es un resultado vacío.

<a id="optional-sustained-rate-limiter-no-daily-cutoff"></a>

### Limitador opcional por tasa sostenida (sin corte diario)

El modo predeterminado, `ORIGIN_LIMIT_MODE=daily`, conserva los límites diarios y un formato de registro compatible con versiones anteriores. Use `ORIGIN_LIMIT_MODE=rate` solo cuando un operador haya aprobado un perfil sostenido de consultas en tiempo real. En ese modo son obligatorios los cuatro parámetros globales: `ORIGIN_RT_REFILL_PER_MIN`, `ORIGIN_RT_BURST`, `ORIGIN_RT_REFILL_PER_HOUR` y `ORIGIN_RT_HOUR_BURST`.

Cada consulta física de tiempo real gasta un token de **ambos** depósitos. La recarga es continua a las tasas configuradas, la ráfaga limita los tokens que pueden acumularse y cero desactiva ese depósito. Una tasa no es una cuota estricta por ventana móvil: una ráfaga acumulada puede gastarse además de la recarga.

Los depósitos por minuto y por hora se guardan de forma atómica en el registro bloqueado del origen. La primera activación o un cambio de perfil empiezan vacíos, sin ráfaga gratuita; un reinicio con el mismo perfil conserva los tokens y la recarga realmente transcurrida. Un reloj que retrocede o un estado corrupto fallan de forma cerrada. La telemetría diaria se sigue registrando y se reinicia según la fecha de Madrid, pero no detiene el tiempo real en este modo. Las consultas estáticas están desactivadas por defecto en este modo. `ORIGIN_STATIC_RATE_ENABLED=true` las permite expresamente: gastan de los mismos depósitos que el tiempo real, dejan al menos dos tokens en cada uno, ceden el paso a la demanda ordinaria y solo se admiten dentro de la ventana de `ORIGIN_STATIC_RATE_START_HOUR` a `ORIGIN_STATIC_RATE_END_HOUR`, en hora de Madrid. Se mantienen el intervalo mínimo, la concurrencia compartida, la autorización, el respeto a `Retry-After` y el cortacircuitos.

La demanda auxiliar opcional se configura con `ORIGIN_AUX_REFILL_PER_MIN` y `ORIGIN_AUX_BURST` (ambos 0 por defecto, máximo 1). Una consulta auxiliar real gasta los dos tokens globales y uno auxiliar, deja al menos dos tokens en **cada** depósito global y no puede reservar mientras haya trabajo físico ordinario activo o en espera. En este modo, la demanda ordinaria en cola va antes que la auxiliar, que nunca se adelanta al trabajo directo ni elude el límite global. Su recuento diario es solo telemetría, separado del campo auxiliar acotado del registro anterior. No hay exploración ni reintentos autónomos.

En el modo por tasa, `/ready` y `/gtfs/status` informan de `mode: "rate"`, los `counts` diarios de telemetría, `limits: {total:null, static:0, realtime:null}` (`static` es 0 con el carril estático desactivado y null cuando se activa con `ORIGIN_STATIC_RATE_ENABLED`; entonces `staticRate` informa de la ventana horaria y, en el modo adaptativo, de la fase), el `remaining` en tokens enteros, la telemetría `auxiliary` con su admisión efectiva restante, y `rate`, con la recarga, la ráfaga y los niveles por minuto, hora y auxiliar, además de `nextAvailableAt` y `auxiliaryNextAvailableAt` (null si no hay disponibilidad prevista). `resetAt` es null; `telemetryResetAt`, la medianoche de Madrid, es solo informativo.

Una denegación local por falta de tokens devuelve HTTP 429 con `origin_rate_limited`, `origin_auxiliary_rate_limited` u `origin_auxiliary_priority`, y un `Retry-After` breve cuando se conoce el siguiente momento disponible. Nunca se marca como agotamiento del presupuesto diario. Una pausa ya activa por un 429 del origen tiene prioridad. Las lecturas solo de caché no cambian: no gastan tokens físicos ni pueden fabricar pruebas de respuesta vacía.
