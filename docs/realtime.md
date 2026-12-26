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

### Exact-scope cached stop observations and optional predecessor admission

The existing version-1 private demand endpoint accepts a single optional ETA
`shapeIds` entry to scope the stop request to that exact GTFS variant. A scoped
request must use stops served by that variant; inactive service does not dispatch.
Existing unscoped ETA/GPS requests retain their original semantics.

For a pure lookup of previously materialized observations, supply `cacheOnly:true`
with `kind:"stop-predictions"`, exact `staticSha256`, one `shapeIds` variant,
and one to eight `stopIds`. This validates the current published generation and
variant-stop membership locally. It does not enqueue, refresh, re-materialize
cross-context raw data, change demand counters, or reserve an origin request.
Ordinary HTTP authorization and request-rate controls still apply. The response
is HTTP 200 after successful scope validation (even if no cache is available)
and contains `observations` per requested stop with exact `stopId`, `shapeId`,
`status` and, for a successful receipt, `receivedAt`. Statuses:

- `fresh`: genuine current prediction rows for that exact scope;
- `fetched_no_eta`: a valid successful current receipt proves no genuine ETA for
  that exact variant, not a miss, failure, stale response, malformed payload or
  filtered/expired real estimate, or a previous empty receipt superseded by a
  newer failed/pending refresh;
- `pending`: the exact context already has an outstanding refresh;
- `inactive`: no eligible service at that variant-stop;
- `unavailable`: no valid proof, with a reason (for example `cache_miss`,
  `cache_expired`, `source_error`, `source_invalid`, `eta_unusable_or_expired`,
  or an origin budget/cooldown reason).

Scoped ordinary demands also include those observations. Consumers must not
interpret generic `availableStopIds` as proof of fetched-no-ETA. A generation
change or a cold/restarted in-memory cache cannot fabricate empty-source proof.

### Exact-scope cached vehicle positions

`kind:"vehicle-positions"` supports `cacheOnly:true` with exact
`staticSha256` and exactly one `shapeIds` entry known to the requested route.
This is a materialized read, never an interest admission, queue operation,
refresh, source call or demand counter change; the ordinary HTTP authorization
and request-rate controls still apply. The response is HTTP 200 after valid
scope verification and includes `cacheOnly:true`, `status` (`fresh`, `pending`
or `unavailable`), exact shape coverage and `positions`. Rows retain their
original `receivedAt` and increasing `ageSeconds`, at most 90 seconds old.
A successfully materialized exact receipt (including a genuine empty response)
includes a top-level `receivedAt` from that exact shape, not the oldest receipt
of a mixed cache/batch. An omitted shape key is not a successful empty payload.
A malformed, conflicting, expired, failed or inactive observation cannot claim
a fresh empty receipt. An exact pending job
reports `pending`, retaining a still-valid previous receipt if present; a read
never starts or retries the job. No cross-route rematerialization, trip IDs or
inferred measured vehicle timestamps. Wrong static SHA yields 409; a bad
route/shape scope is rejected. Ordinary GPS response semantics remain unchanged;
valid singleton exact-SHA demands may additionally include the same trustworthy
`receivedAt` field. Consumers must not treat a legacy empty position list alone
as proof of a successful scoped observation.

A positive exact-scope position can remain available during an outstanding
refresh or a positively classified temporary transport/rate/queue failure, only
up to its **original** 90-second receipt lifetime. This is not a new successful
read: `status` is `pending` or `unavailable`, `coverage.retained:true`,
`coverage.retainedReason` identifies the bounded reason (`pending`, `network`,
`http`, `budget`, or `queue`), and the unchanged original `receivedAt` and
positions are returned. The exact normal singleton request can expose this same
marker; route-wide legacy responses retain their original semantics. No refresh
or retry is added. A successful current response with an explicitly present
empty shape clears prior positions. An omitted shape, malformed/conflicting
payload, access denial, unknown failure, contradictory repeated receipt,
static-generation mismatch or expired receipt never provides retained proof;
a subsequent transient cannot resurrect such invalidated evidence. Retained
positions do not create or renew linked trip evidence.

An optional private caller may explicitly mark an ordinary, exact-SHA,
single-variant and single-stop demand `admissionClass:"auxiliary"`. This is not a
new endpoint or budget bypass. In legacy daily mode, the physical ledger permits **at most 50** such
origin estimate attempts per Madrid service day, within (not additional to)
the existing realtime and total origin caps. Optional rate mode instead uses
the bounded auxiliary token bucket and direct-demand reserve documented below. It is disabled by default;
`ORIGIN_AUXILIARY_DAILY_MAX_REQUESTS` must be explicitly configured (0–50) by
an operator. The durable ledger reserves and counts before each actual physical
transport, including failures; cache hits and coalesced requests consume no new
reservation. `/ready` and `/gtfs/status` budget diagnostics include additive
`auxiliary:{limit,count,remaining}` while existing totals and limits stay
unchanged. No autonomous predecessor selection or background retries occur in
this API; the authorized consumer chooses at most one relevant earlier stop.

### Experimental linked-only GTFS-RT under demand

`LINE_DEMAND_LINK_MODE=disabled` (default) does not run the matcher. `shadow`
can assess previously demanded, fresh real stop estimates and positions without
new origin calls: exact static cohort, shape, date, held-out stop, two independently
received rounds and movement/receipt thresholds must all agree. Independent ETA
and route-only vehicle position APIs remain unchanged. `publish` is experimental
and should never be enabled without independently verified actual positive links
and false-positive review. Synthetic tests only establish mechanics.

Private `/v1/gtfs/aggregate/linked-trip-updates` and
`/v1/gtfs/aggregate/linked-vehicle-positions` return `FULL_DATASET` protobuf
with only certified native trip/date identities, or an empty dataset in disabled/shadow
or when no current proof survives. GET does not trigger a source query. A shared
private demand token, if configured, applies; do not expose these feeds without
private ingress. Vehicle payloads do not invent measurement timestamps. Existing
route-only VP endpoint is not a suitable linked feed for an itinerary planner.
A passenger requesting one stop cannot provide the multiple independent stop
observations necessary to establish a trip identity; empty is expected.


### Optional sustained rate limiter (no daily cutoff)

The default `ORIGIN_LIMIT_MODE=daily` retains the existing daily limits and
rollback-compatible ledger schema. Set `ORIGIN_LIMIT_MODE=rate` only when an
operator has approved a sustained realtime request profile. In rate mode all
four global parameters are required: `ORIGIN_RT_REFILL_PER_MIN`,
`ORIGIN_RT_BURST`, `ORIGIN_RT_REFILL_PER_HOUR`, `ORIGIN_RT_HOUR_BURST`.
Every actual physical realtime request consumes one token from **both** buckets;
refill is continuous at the configured sustained rates, bursts bound tokens
that can accumulate, and zero disables that bucket. A rate is not a hard
rolling-window quota: an accumulated burst can be spent in addition to refill.
The minute/hour buckets persist atomically within the existing locked origin
ledger. First activation or profile change starts empty (no new free burst);
restart with unchanged profile preserves tokens and actual elapsed refill. A
reversed clock or corrupt state fails closed. Legacy daily telemetry is still
recorded/reset on the Madrid date, but does not stop realtime in rate mode.
Static origin requests remain disabled independently; static generation needs a
separate authorized budget/schedule. Existing minimum gap, shared concurrency,
authorization and positive Retry-After/circuit breaker remain in effect.

Optional auxiliary demand is configured by `ORIGIN_AUX_REFILL_PER_MIN` and
`ORIGIN_AUX_BURST` (both default 0, each maximum 1). An actual auxiliary
transport consumes both global tokens plus an auxiliary token; it leaves at
least two tokens in **each** global bucket and cannot reserve while ordinary
physical work is active or waiting. Ordinary queued demand precedes auxiliary
in this mode. Auxiliary work is never queued ahead of direct work and cannot
bypass the global cap. Its daily count is telemetry only, separate from the
legacy bounded auxiliary ledger field. No autonomous scanning/retries occur.

In rate mode `/ready` and `/gtfs/status` report `mode: "rate"`, daily telemetry
`counts`, `limits: {total:null, static:0, realtime:null}`, whole-token
`remaining`, `auxiliary` telemetry and effective remaining admission, and
`rate` with minute/hour/auxiliary refill, burst, token levels and
`nextAvailableAt`/`auxiliaryNextAvailableAt` (null when unavailable indefinitely).
`resetAt` is null; Madrid midnight `telemetryResetAt` is for reporting only.
Local token denial uses HTTP 429 `origin_rate_limited`,
`origin_auxiliary_rate_limited` or `origin_auxiliary_priority`, with a short
Retry-After when a next time is known, never a daily budget exhaustion marker.
Existing source 429 cooldown takes precedence. Cache-only reads are unchanged,
consume no physical tokens and cannot synthesize empty-source evidence.
