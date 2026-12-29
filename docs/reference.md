# Referencia de configuración y API

Servicio independiente y no oficial de caché para datos de transporte de Castilla y León. Expone consultas de topología, horarios y estimaciones y permite generar archivos GTFS estáticos y feeds GTFS Realtime para un catálogo configurable de líneas.

El proyecto no está afiliado a la Junta de Castilla y León ni al proveedor de datos. El acceso al origen y la reutilización de sus datos deben estar autorizados conforme a las condiciones aplicables. No se distribuyen datos, catálogos reales, credenciales ni datos de explotación con el código.

## Características

- API HTTP de consulta con caché, recepción identificable, límites de concurrencia, presupuesto persistente de peticiones y espera compartida ante limitación.
- Generación incremental de GTFS estático por línea y agregado consolidado opcional, con validación y publicación atómica.
- Posibilidad de programar la actualización de horarios una vez al día. Ante errores se conserva la última generación válida.
- GTFS Realtime de posiciones de vehículos y actualizaciones de viajes, con muestreo y controles conservadores de asociación. No se garantiza cobertura completa, exactitud de las predicciones ni disponibilidad del origen. Una posición puede no tener una expedición identificada.
- Persistencia local, comprobación SHA-256 del agregado, estados de disponibilidad y supervisión del planificador.

No se inventan horarios, identificadores de viaje ni tiempos de medición GPS. La hora de recepción no equivale a la de medición. La inferencia funciona en modo de observación (`shadow`) por defecto; la publicación inferida, las actualizaciones de viajes agregadas, las predicciones independientes y la reutilización experimental entre fechas son opciones explícitas, no capacidades de cobertura certificada.

## Inicio con Docker

Requisitos: Docker y Docker Compose. Copie `.env.example` a `.env` y mantenga fuera del repositorio toda configuración local. Desde la raíz:

```sh
docker compose build
docker compose up -d
curl -fsS http://127.0.0.1:3102/v1/health
```

Sin selección no se ejecutan trabajadores ni agregados. Las consultas directas funcionan con límites predeterminados finitos. Con selección se activa la generación diaria y el agregado de posiciones cuando hay una generación válida. El puerto se vincula a la interfaz local y los datos publicados se guardan en un volumen persistente. En un despliegue privado, retire la publicación de puertos y conecte el servicio únicamente a las redes de contenedores necesarias, con un proxy de salida autorizado si procede. La publicación del código fuente no requiere exponer la API públicamente. El estado de salud del proceso no acredita disponibilidad de horarios.

### Configuración del acceso

- `ORIGIN_URL`: URL base del origen compatible. El acceso predeterminado es directo por HTTPS; `OUTBOUND_PROXY_URL` selecciona opcionalmente un proxy SOCKS5 autorizado. No hay fallback directo si el proxy falla ni reintentos para eludir un 401/403/429. La validación TLS se mantiene activa.
- `ORIGIN_DAILY_MAX_REQUESTS`, `ORIGIN_STATIC_DAILY_MAX_REQUESTS`, `ORIGIN_REALTIME_DAILY_MAX_REQUESTS`, `ORIGIN_MIN_INTERVAL_MS`: límites por defecto de 5.000 consultas totales, 3.000 estáticas, 2.000 dinámicas por día y un segundo entre peticiones. Son valores conservadores del cliente, no cuotas oficiales; ajústelos según el acceso autorizado. Vacío aplica valores predeterminados; cero limita el presupuesto correspondiente. `ORIGIN_MAX_CONCURRENT=1` es un punto de partida conservador. El modo opcional `ORIGIN_LIMIT_MODE=rate` sustituye el corte diario de realtime por una tasa sostenida configurable; véase [rate mode](realtime.md#optional-sustained-rate-limiter-no-daily-cutoff).
- `STATIC_TTL_MS`, `SCHEDULE_TTL_MS`, `REALTIME_TTL_MS`, `STALE_MAX_MS`, `CACHE_MAX_ENTRIES` y `ORIGIN_TIMEOUT_MS`: límites de caché y transporte. Una respuesta anterior se identifica como `stale`, nunca como nueva. `NEGATIVE_TTL_MS` (30 s por defecto, 0 lo desactiva) recuerda un 404 del origen al pedir un único recurso por su identificador (estimaciones de una parada, llegadas de una expedición o geometría de una variante), para no repetir la consulta. Las respuestas de más de 2 KiB no se recuerdan.
- `CLIENT_MISS_LIMIT_PER_MINUTE`: máximo opcional, por cliente y minuto, de consultas que no están en caché; al superarlo se responde 429 `client_rate_limited`. Cero (predeterminado) lo desactiva. En IPv6 se cuenta por bloque `/64`. Se distinguen hasta 10.000 clientes por minuto; los que no caben comparten un único cupo. Detrás de un proxy inverso, indique la cabecera con la dirección del cliente en `CLIENT_ADDRESS_HEADER` y las direcciones o rangos CIDR de los proxies, separados por comas, en `TRUSTED_PROXY_ADDRESSES`: la cabecera se ignora si no la envía uno de ellos. El planificador interno queda exento porque se identifica con una clave que cambia en cada arranque y solo se envía, sin pasar por ningún proxy, a la dirección, la familia (IPv4 o IPv6) y el puerto donde escucha el servicio. Si cambia `LINE_SOURCE_URL`, indique una IP de esa familia: los nombres, incluido `localhost`, no quedan exentos. Con `HOST=::` solo se autoriza IPv6. No sustituye al control de acceso ni se aplica a `/v1/realtime/interest`, que tiene su propio límite.

No incluya claves, direcciones privadas, contraseñas ni datos de cuentas en el repositorio. La limitación 429 activa una pausa compartida; 401/403 bloquean por defecto las consultas hasta [revisión del operador](operational-availability.md#desbloquear-el-acceso-al-origen). Si el acceso autorizado admite comprobaciones puntuales, puede habilitarse `ORIGIN_ACCESS_RECOVERY_ENABLED=true` para recuperar solo consultas dinámicas mediante demanda normal, según el procedimiento documentado. El presupuesto se mantiene a través de reinicios y se reinicia al cambiar el día en Europe/Madrid.

### Selección de líneas y exportación

Elija los UUID de las líneas consultando `/v1/lines`. En el archivo `.env`:

```dotenv
LINE_SELECTION=["00000000-0000-4000-8000-000000000001"]
```

El UUID mostrado es sintético; use identificadores reales. `LINE_SELECTION=all` es una selección explícita de todas las líneas; sin selección o con `[]` no hay trabajadores. El catálogo se resuelve mediante la caché local de líneas y operadores, se valida y persiste. Un error o una selección inválida no sustituye el catálogo previo por datos parciales; se reintenta a los 30 minutos.

Se recomienda una selección pequeña. El modo `all` puede abarcar miles de líneas y la preparación completa puede superar ampliamente el presupuesto predeterminado. El planificador conserva el avance por línea y rota el punto de inicio entre días y presupuestos agotados. Los GTFS por línea pueden publicarse progresivamente; el agregado completo exige todas las líneas actualizadas satisfactoriamente en el mismo día y no se garantiza que toda la región pueda cubrirse con el presupuesto diario. El estado muestra cobertura conocida; nunca se presenta un agregado parcial como completo. Ajuste únicamente el presupuesto autorizado, no elimine el registro para reiniciar las cuotas.

Las opciones previas `LINE_CATALOG_FILE` y `LINE_LIST_JSON` siguen disponibles como alternativas, no simultáneamente con LINE_SELECTION. El horario predeterminado es 03:00 de Europe/Madrid y el horizonte es de 31 días. El modo incremental reutiliza evidencia vigente y revisa listas rotativamente. La reutilización entre fechas queda deshabilitada. Consulte [eficiencia y presupuesto](static-efficiency.md) y [plantillas](templates.md).

Con selección se activa el planificador y el agregado estático, salvo `LINE_UPDATES_ENABLED=false` o `LINE_AGGREGATE_ENABLED=false`. Por defecto el tiempo real se actualiza exclusivamente bajo demanda explícita mediante POST /v1/realtime/interest (consultas GET agregadas no generan tráfico al origen). Desactive todo RT con `LINE_AGGREGATE_RT_ENABLED=false`, o desactive posiciones y predicciones individualmente con `LINE_AGGREGATE_VP_ENABLED=false` y `LINE_AGGREGATE_PREDICTIONS_ENABLED=false`. El antiguo modo de sondeo periódico solo funciona mediante `LINE_AGGREGATE_RT_MODE=periodic` y los carriles habilitados explícitamente; tiene mayor coste y cobertura parcial. Consulte [tiempo real bajo demanda](realtime.md#tiempo-real-bajo-demanda).

## API HTTP

Las rutas admiten el prefijo `/v1`. Las consultas siguientes utilizan GET; las respuestas normalizadas contienen `data` y `meta` (incluyendo recepción y estado de caché).

| Ruta | Parámetros / función |
| --- | --- |
| `/v1/health` | Disponibilidad del proceso |
| `/v1/ready` | Agregado verificado y cobertura de hoy |
| `/v1/lines`, `/v1/routes`, `/v1/stops`, `/v1/routeStops` | Topología |
| `/v1/operators`, `/v1/provinces`, `/v1/municipalities`, `/v1/version` | Catálogo y versión de topología |
| `/v1/geometry` | `routeAppId` |
| `/v1/trips` | `organizationAppId`, `routeAppId`, `date` |
| `/v1/arrivals` | `organizationAppId`, `serviceJourneyAppId`, `date` |
| `/v1/estimations` | `routePointAppId` |
| `/v1/positions` | `routeIds` (UUID separados por comas, máx. 50) |
| `/v1/gtfs/status` | Planificador, cobertura y estado conocido |
| `/v1/gtfs/lines/{UUID}/gtfs-static.zip` | ZIP por línea |
| `/v1/gtfs/lines/{UUID}/trip-updates`, `…/vehicle-positions` | GTFS Realtime (protobuf) por línea |
| `/v1/gtfs/lines/{UUID}/diagnostics` | Diagnósticos |
| `/v1/gtfs/aggregate/gtfs-static.zip` | ZIP consolidado |
| `/v1/gtfs/aggregate/status` | Cobertura y generación del agregado |
| `/v1/gtfs/aggregate/trip-updates`, `…/vehicle-positions` | GTFS Realtime agregado, opcional |
| `/v1/gtfs/aggregate/stop-predictions` | Extensión JSON opcional, predicciones independientes sin identificar un viaje; no es GTFS-RT ni garantiza cobertura |

`date` usa YYYY-MM-DD; la interfaz compatible admite también una hora ISO 8601 y la reenvía tal cual. La interfaz compatible, bajo `/mobileappgatewayserviceapi/api/`, conserva los cuerpos del origen y añade `X-Cache-Status` y `X-Received-At`. Expone las rutas de topología, cartografía, horarios, estimaciones, posiciones e incidencias compatibles; posiciones e incidencias usan POST JSON de consulta. En las rutas con equivalente en `/v1` se exigen y validan los mismos parámetros, y los demás se ignoran.

Las respuestas JSON de datos del origen a partir de 16 KB se envían comprimidas a los clientes que lo indican con `Accept-Encoding: gzip`; por ejemplo, `/v1/routeStops` pasa de unos 10 MB a 1 MB. Se conservan preparadas hasta 48 MB. Si hay dos compresiones en marcha o falla una, se responde sin comprimir. Un cliente que excluye la respuesta sin comprimir (`identity;q=0`) la recibe siempre en gzip, aunque sea pequeña; si en ese momento no es posible, recibe un 503 con `Retry-After`, y si tampoco acepta gzip, un 406. Con `curl`, use `--compressed`.

### Disponibilidad y tiempo real

El ZIP consolidado incluye `feed_info.txt`, con el editor y las fechas que cubre, tengan o no servicio. Los ZIP por línea no lo llevan. `feed_version` cambia cuando cambian los datos, incluidos los nombres de los operadores, o las fechas cubiertas. En una instalación propia, indique su editor con `GTFS_PUBLISHER_NAME`, `GTFS_PUBLISHER_URL` y `GTFS_CONTACT_URL` (URL completas); se aplican en la siguiente generación. Con una URL no válida no se publica un agregado nuevo: se conserva el anterior y el motivo figura en `/v1/gtfs/aggregate/status`. Los operadores figuran en `agency.txt`.

Un agregado verificado que cubre el día actual permanece utilizable aunque falle una actualización. Cuando caduca, `/v1/ready` devuelve 503; el ZIP se conserva como histórico e incluye `X-Aggregate-Status: expired`, `X-Aggregate-Date-From/To` y `X-Generation-Id`. Los consumidores deben comprobar estado y cobertura antes de importar. Una generación corrupta o ausente no se sirve. Véase [disponibilidad operativa](operational-availability.md).

Los ZIP incluyen `ETag`. Guárdelo y envíelo en `If-None-Match`: si no hay una versión nueva, la respuesta es 304 sin contenido. Un ZIP que no coincide con la huella de su generación no se sirve (503); los ZIP de línea generados antes de incluir esa huella no se pueden comprobar. Cada ZIP de línea se comprueba una sola vez mientras no cambie el fichero, con dos comprobaciones simultáneas como máximo, y se envía por partes sin cargarlo entero en memoria; los que superan 256 MiB devuelven 503. `CORS_ALLOW_ORIGIN` permite llamar a la API desde un navegador en los sitios indicados, separados por comas (`*` para cualquiera); vacío por defecto. CORS no es un control de acceso.

El RT agregado usa snapshots materializados y no dispara consultas al origen por cada lectura HTTP. Por defecto se activa el modo bajo demanda con una selección válida; las lecturas agregadas solo consumen la caché y no provocan nuevas consultas. Una respuesta vacía no demuestra ausencia de servicio. Una asociación incierta se descarta; las posiciones sin asociación no identifican un viaje. Los feeds no disponibles devuelven 503. Existe una extensión JSON opcional de predicciones independientes que **no forma parte de GTFS Realtime**. Consulte [tiempo real](realtime.md) para contratos, límites y modos.

## Horas y cambio de hora

Los horarios se cuentan desde el mediodía menos 12 horas, como exige GTFS. Por eso, los dos días al año en que cambia la hora, `stop_times.txt` puede no coincidir con la hora local. En el cambio de octubre, los viajes que salen entre las 00:00 y las 00:59 pertenecen al día de servicio anterior y usan un servicio propio, con el sufijo `-previous`.

## Desarrollo

Node.js 24 LTS (24.22.3 o posterior dentro de la versión 24), Python 3 con zoneinfo, y sistema POSIX.

```sh
npm ci
npm test
npm start
```

`npm run lint` revisa el JavaScript con [ESLint](https://eslint.org/) y el formato de `src.js` con [Prettier](https://prettier.io/); `npm run format` lo corrige. `npm run lint:python` revisa el Python con [Ruff](https://docs.astral.sh/ruff/), que se instala aparte. Los linters solo buscan errores reales, no estilo. Son herramientas de desarrollo: la imagen de Docker no las incluye.

Las pruebas usan datos sintéticos, un servidor local y transporte simulado; no necesitan acceder al origen. Los archivos de datos publicados, capturas, resultados de pruebas de campo y archivos de configuración real quedan fuera del repositorio. Dirija las pruebas a un origen simulado.

## Licencia

El código de este proyecto se distribuye bajo [GNU Affero General Public License, versión 3, únicamente (AGPL-3.0-only)](../LICENSE). Véase [DEPENDENCIES.md](../DEPENDENCIES.md) para dependencias de terceros. Los datos del proveedor, los servicios externos y sus marcas tienen sus propias condiciones; no se relicencian ni se conceden permisos sobre ellos mediante esta licencia.

Al ofrecer una versión modificada del servicio por red, facilite a los usuarios el acceso al código fuente correspondiente conforme a la sección 13 de la AGPL.

### Municipio de las paradas (opcional)

`LINE_STOP_METADATA_ENABLED=true` activa un archivo complementario, desactivado por defecto. `GET /v1/gtfs/aggregate/stop-metadata?sha256=<SHA-256 del ZIP agregado>` devuelve `{ "schemaVersion":1, "feedSha256":"…", "stops":[{"stopId":"…", "municipality":"…"}] }`. Indique el SHA del archivo estático que haya importado para evitar discrepancias. Se devuelve 503 si no se puede validar la cobertura del archivo o la identidad de la generación, y 404 si está desactivado. Una petición de metadatos nunca consulta el origen. Se conservan los nombres de municipio del origen y los identificadores de parada del GTFS no cambian; no se reutiliza ningún campo estándar de GTFS.

La generación nocturna del agregado puede refrescar este archivo tras publicar correctamente el estático, con los catálogos generales de topología y municipios en caché y dentro del presupuesto existente. Si falla, no se tocan el archivo estático ni el complementario aceptado anteriormente. No se hacen consultas por parada. Para completar una generación previa sin tráfico hacia el origen, use archivos guardados y autorizados:

```sh
python3 feeds/stop-metadata.py --directory "$LINE_DATA_DIR" \
  --stops /ruta/a/topology-stops.json \
  --municipalities /ruta/a/cartography-municipalities.json
```

El comando valida todos los identificadores de parada del agregado con la clave exacta de municipio del origen, formada por dos campos, y comprueba el hash del ZIP. Los datos y los hashes internos se guardan en el volumen de datos, no en el repositorio. Los ZIP de las generaciones no cambian. Los metadatos son opcionales para los consumidores y no afectan a la disponibilidad ni al tiempo real.

### Nombres de operadores y actualización sin conexión

Las exportaciones estáticas conservan el identificador de operador del origen en `agency_id`. En `agency_name` se prefiere el nombre oficial del operador (`sOperator`) a la denominación de la concesión (`sName`). Si falta, se usa la denominación del origen y, en último término, el identificador del operador. No cambia ningún identificador de línea, viaje, parada o servicio.

Para actualizar los nombres en una generación existente sin volver a consultar los horarios, use un catálogo oficial de operadores guardado previamente y un directorio de salida nuevo:

```sh
python3 feeds/rebuild-agency-names.py \
  --source-directory /ruta/a/generacion/anterior \
  --output-directory /ruta/a/generacion/nueva \
  --operators /ruta/a/operators.json
```

El comando copia sin cambios las capturas y sus fechas de recepción originales, asigna nuevos identificadores inmutables de generación, cambia solo `agency_name`, valida cada línea con el validador habitual y construye el agregado normal. Se niega a publicar si cambia cualquier otra tabla GTFS y nunca modifica los datos de partida. Si los metadatos de paradas están activados, regenérelos aparte para el SHA del nuevo agregado, a partir de datos guardados, antes de ponerlo en servicio. No copie los registros de consultas al origen de los directorios de partida; conserve el presupuesto persistente del despliegue.
