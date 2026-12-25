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

## Validación limitada

Una validación en sombra compara candidatos con una correspondencia independiente y registra aciertos, errores, abstenciones y antigüedad. Debe incluir sentidos, paradas repetidas, fechas de servicio y cruces de medianoche. Sin verdad de referencia no se puede estimar precisión de asociación.

Para una comprobación autorizada posterior, seleccionar como máximo dos líneas y seis paradas por línea. Tomar tres rondas separadas aproximadamente 45 segundos, dentro de la ventana de frescura del algoritmo. El máximo previsto es 36 consultas de estimaciones y seis lotes de posiciones antes de deduplicación. Usar horarios estáticos locales. Detenerse ante 401, 403 o 429 y respetar las condiciones de acceso. Las consultas compartidas por parada reducen duplicados entre líneas cuando las paradas coinciden. No se presume que el origen devuelva todas las líneas o todas las estimaciones.

## Carga de consultas

La inferencia consulta por defecto como máximo cuatro paradas por variante con servicio previsto y 36 por línea, dentro de una ventana de 20 minutos anteriores y posteriores. `LINE_RT_MAX_STOPS_PER_ROUTE`, `LINE_RT_MAX_STOPS_TOTAL`, `LINE_RT_LOOKAHEAD_SECONDS` y `LINE_RT_LOOKBEHIND_SECONDS` configuran los límites. Se reutilizan paradas compartidas y muestras recientes. Las posiciones se solicitan por lotes de variantes activas, independientemente de las estimaciones. Las consultas de ETA directa por parada no dependen del muestreo. Las paradas no muestreadas no implican ausencia de estimaciones ni cobertura completa.

### Optional independent stop predictions (non-GTFS extension)

When aggregate realtime, `LINE_AGGREGATE_TU_ENABLED=true` and `LINE_AGGREGATE_PREDICTIONS_ENABLED=true`
are enabled, `GET /v1/gtfs/aggregate/stop-predictions` returns JSON with
`version: 1`, `generationId`, `coverage`, and `predictions`. Each prediction
has the static GTFS `routeId` and `stopId`, an opaque source `predictionId`
(the source variant and operational expedition, not a GTFS trip ID),
`arrivalTime` and `receivedAt` (UTC ISO timestamps), and `ageSeconds`.
Only observations marked real by the source, with known static route/stop
and fresh reception, are included; past arrivals are removed. A prediction
does not identify a static scheduled trip or a particular GPS vehicle.
The optional `shapeId` is the exact source variant identity, while `destination`, when present, is the uniquely agreed validated static headsign for that variant and stop across the service dates considered. Neither establishes trip identity.
The same existing bounded TripUpdates collector materializes the cache; a
read never requests more data from the origin. Coverage is sampling-based:
absence is not proof of no service. The endpoint returns 503 when no fresh
line sample is available. Standard TripUpdates remain conservative.

For opt-in aggregate GPS batching, `LINE_AGGREGATE_VP_BATCH_VARIANTS=true`
plans active variants across the published aggregate before requesting them.
It groups up to 16 active variants in each shared cached positions request,
up to four sequential requests per cycle at a minimum 30-second interval.
No variant requests are made for inactive scheduled service. Above 64 active
variants the collector fails closed; failed chunks cause affected lines to be
omitted, not silently reported as empty. This option is enabled by default for a configured line selection.
TripUpdates and stop-prediction estimation budgets remain unchanged.
