# Índice de configuración

Todas las variables de entorno, con su valor por defecto. Para empezar solo hace falta `LINE_SELECTION`; el resto puede omitirse. Con Docker se definen en `.env`.

- [Servicio y acceso](#servicio-y-acceso)
- [Presupuesto de consultas al origen](#presupuesto-de-consultas-al-origen)
- [Caché de respuestas](#caché-de-respuestas)
- [Selección de líneas y planificación](#selección-de-líneas-y-planificación)
- [Tiempo real bajo demanda](#tiempo-real-bajo-demanda)
- [Tiempo real periódico](#tiempo-real-periódico)
- [Generación de horarios](#generación-de-horarios)
- [Opciones experimentales](#opciones-experimentales)

## Servicio y acceso

| Variable | Por defecto | Función |
| --- | --- | --- |
| `BIND_ADDRESS` | `127.0.0.1` | Dirección del equipo en la que Compose publica el puerto |
| `PORT` | `3102` | Puerto |
| `HOST` | `0.0.0.0` | Dirección de escucha del proceso (solo sin Compose) |
| `ORIGIN_URL` | Origen público | URL base del origen compatible |
| `OUTBOUND_PROXY_URL` | Vacío | Proxy SOCKS5 autorizado hacia el origen |
| `ORIGIN_TIMEOUT_MS` | `10000` | Espera máxima de cada consulta al origen |
| `CORS_ALLOW_ORIGIN` | Vacío | Sitios desde los que un navegador puede llamar a la API, separados por comas (`*`, cualquiera) |
| `CLIENT_MISS_LIMIT_PER_MINUTE` | `0` (desactivado) | Consultas fuera de caché por cliente y minuto |
| `CLIENT_ADDRESS_HEADER` | Vacío | Cabecera con la dirección del cliente, detrás de un proxy inverso |
| `TRUSTED_PROXY_ADDRESSES` | Vacío | Proxies de los que se acepta esa cabecera (direcciones o rangos CIDR) |

## Presupuesto de consultas al origen

Detalle en [presupuesto del origen](static-efficiency.md#presupuesto-del-origen) y [límite por tasa](realtime.md#limitador-opcional-por-tasa-sostenida-sin-corte-diario).

| Variable | Por defecto | Función |
| --- | --- | --- |
| `ORIGIN_LIMIT_MODE` | `daily` | `daily`, límites diarios; `rate`, tasa sostenida |
| `ORIGIN_ACCESS_RECOVERY_ENABLED` | `false` | Recuperación de acceso autorizada bajo demanda, de un solo intento; requiere modo `rate` y concurrencia 1 |
| `ORIGIN_ACCESS_RECOVERY_COOLDOWN_SECONDS` | `3600` | Pausa antes de la comprobación autorizada; entero entre 300 y 3600 segundos. Un cambio se aplica a nuevos bloqueos, no a pausas ya registradas |
| `ORIGIN_DAILY_MAX_REQUESTS` | `5000` | Consultas totales por día |
| `ORIGIN_STATIC_DAILY_MAX_REQUESTS` | 60 % del total, máx. `3000` | Consultas estáticas por día |
| `ORIGIN_REALTIME_DAILY_MAX_REQUESTS` | El resto del total, máx. `2000` | Consultas de tiempo real por día |
| `ORIGIN_AUXILIARY_DAILY_MAX_REQUESTS` | `0` | Consultas auxiliares por día (0–50) |
| `ORIGIN_MIN_INTERVAL_MS` | `1000` | Separación mínima entre consultas |
| `ORIGIN_MAX_CONCURRENT` | `1` | Consultas simultáneas (1–16) |
| `ORIGIN_FAILURE_THRESHOLD` | `3` | Fallos seguidos que abren el cortacircuitos |
| `ORIGIN_FAILURE_BACKOFF_MS` | `30000` | Pausa del cortacircuitos |
| `ORIGIN_RT_REFILL_PER_MIN`, `ORIGIN_RT_BURST` | Sin valor | Recarga y ráfaga por minuto; obligatorias en modo `rate` |
| `ORIGIN_RT_REFILL_PER_HOUR`, `ORIGIN_RT_HOUR_BURST` | Sin valor | Recarga y ráfaga por hora; obligatorias en modo `rate` |
| `ORIGIN_AUX_REFILL_PER_MIN`, `ORIGIN_AUX_BURST` | `0` | Recarga y ráfaga auxiliares en modo `rate` (máx. 1) |

## Caché de respuestas

| Variable | Por defecto | Función |
| --- | --- | --- |
| `STATIC_TTL_MS` | `3600000` | Vigencia de topología y catálogos |
| `SCHEDULE_TTL_MS` | `300000` | Vigencia de horarios |
| `REALTIME_TTL_MS` | `15000` | Vigencia de estimaciones y posiciones |
| `STALE_MAX_MS` | `60000` | Tiempo adicional en que se sirve una respuesta anterior si el origen falla |
| `NEGATIVE_TTL_MS` | `30000` | Tiempo que se recuerda un 404 del origen; `0` lo desactiva |
| `CACHE_MAX_ENTRIES` | `500` | Número máximo de respuestas en caché |
| `VEHICLE_RETENTION_MS` | `90000` | Tiempo que se conserva un vehículo en `/v1/positions` |

## Selección de líneas y planificación

Detalle en [selección de líneas y exportación](reference.md#selección-de-líneas-y-exportación).

| Variable | Por defecto | Función |
| --- | --- | --- |
| `LINE_SELECTION` | Vacío | Lista JSON de UUID de línea, o `all` |
| `LINE_LIST_JSON`, `LINE_CATALOG_FILE` | Vacío | Alternativas anteriores; no se combinan con `LINE_SELECTION` |
| `LINE_UPDATES_ENABLED` | Activado con selección | Actualización diaria |
| `LINE_AGGREGATE_ENABLED` | Activado con selección | ZIP consolidado |
| `GTFS_PUBLISHER_NAME` | `API Buscyl (no oficial)` | Editor que figura en `feed_info.txt` del ZIP consolidado |
| `GTFS_PUBLISHER_URL` | La página de este proyecto | URL completa del editor |
| `GTFS_CONTACT_URL` | Las incidencias de este proyecto | URL completa de contacto |
| `LINE_STOP_METADATA_ENABLED` | `false` | Municipio de cada parada |
| `LINE_UPDATE_HOUR` | `3` | Hora de la actualización, en Madrid |
| `LINE_UPDATE_DAYS` | `31` | Días que abarca el GTFS |
| `LINE_MAX_PER_PASS` | `32` | Líneas que se intentan en cada pasada |
| `LINE_GENERATION_WORKERS` | `1` | Trabajadores de consulta por línea |
| `LINE_MAX_REQUESTS` | `20000` | Peticiones máximas de cada generación al servicio local |
| `LINE_REQUEST_INTERVAL_MS` | `100` | Separación entre esas peticiones |
| `LINE_DATA_DIR` | `data/lines` (`/app/data/lines` en Compose) | Datos publicados y registro de consultas |
| `LINE_DATA_MOUNT` | Volumen de Docker | Ruta del equipo que Compose monta como directorio de datos |
| `LINE_SOURCE_URL` | El propio servicio | API que consulta el generador |
| `AGGREGATE_MAX_ZIP_BYTES` | `268435456` | Tamaño máximo del ZIP consolidado |

## Tiempo real bajo demanda

Detalle en [tiempo real bajo demanda](realtime.md#tiempo-real-bajo-demanda).

| Variable | Por defecto | Función |
| --- | --- | --- |
| `LINE_AGGREGATE_RT_ENABLED` | Activado con selección | Todo el tiempo real agregado |
| `LINE_AGGREGATE_RT_MODE` | `demand` | `demand` o `periodic` |
| `LINE_AGGREGATE_VP_ENABLED` | `true` | Posiciones de vehículos |
| `LINE_AGGREGATE_PREDICTIONS_ENABLED` | `true` en `demand` | Predicciones por parada |
| `LINE_RT_DEMAND_TOKEN` | Vacío | Token Bearer exigido a quien pide datos |
| `LINE_RT_DEMAND_TTL_MS` | `60000` | Vigencia de lo consultado |
| `LINE_RT_DEMAND_QUEUE_EXPIRY_MS` | `20000` | Espera máxima en cola |
| `LINE_RT_DEMAND_NEGATIVE_MS` | `30000` | Espera tras un fallo |
| `LINE_RT_DEMAND_MAX_QUEUE` | `128` | Claves pendientes como máximo |
| `LINE_RT_DEMAND_REQUESTS_PER_MINUTE` | `120` | Solicitudes admitidas por minuto |
| `LINE_REALTIME_MAX_AGE_MS` | `90000` | Antigüedad máxima de una observación |

## Tiempo real periódico

Solo se aplica con `LINE_AGGREGATE_RT_MODE=periodic`, salvo la correspondencia y la inferencia, que también usan los feeds por línea. Detalle en [modo periódico](realtime.md#modo-periódico-opt-in) e [inferencia](realtime.md#inferencia-conservadora).

| Variable | Por defecto | Función |
| --- | --- | --- |
| `LINE_AGGREGATE_TU_ENABLED` | `false` | Actualizaciones de viajes |
| `LINE_AGGREGATE_VP_BATCH_VARIANTS` | `true` | Agrupa las posiciones de varias variantes |
| `LINE_AGGREGATE_VP_INTERVAL_MS`, `LINE_AGGREGATE_TU_INTERVAL_MS` | `60000`, `30000` | Intervalo de sondeo |
| `LINE_AGGREGATE_VP_BATCH`, `LINE_AGGREGATE_TU_BATCH` | `1` | Líneas por ciclo |
| `LINE_RT_MAX_STOPS_PER_ROUTE`, `LINE_RT_MAX_STOPS_TOTAL` | `4`, `36` | Paradas muestreadas por variante y por línea |
| `LINE_RT_LOOKAHEAD_SECONDS`, `LINE_RT_LOOKBEHIND_SECONDS` | `1200` | Ventana de servicio que se muestrea |
| `LINE_MATCH_MIN_STOPS` | `2` | Paradas mínimas para asociar un viaje |
| `LINE_MATCH_MIN_SPAN_SECONDS` | `60` | Separación mínima entre ellas |
| `LINE_MATCH_MARGIN_SECONDS` | `180` | Margen frente al segundo candidato |
| `LINE_MAX_DELAY_SECONDS`, `LINE_MAX_SPREAD_SECONDS` | `1200`, `600` | Diferencia y dispersión máximas |
| `LINE_DISTANCE_TOLERANCE_METRES` | `800` | Tolerancia de distancia |
| `LINE_INFERENCE_MODE` | `shadow` | `disabled`, `shadow` o `publish` |
| `LINE_INFERENCE_MAX_SCORE_SECONDS` | `300` | Puntuación máxima |
| `LINE_INFERENCE_MAX_SPREAD_SECONDS` | `180` | Dispersión máxima |
| `LINE_INFERENCE_MIN_MARGIN_SECONDS` | `180` | Margen mínimo |
| `LINE_INFERENCE_MAX_DISTANCE_ERROR_METRES` | `400` | Error máximo de posición |
| `LINE_INFERENCE_MIN_ROUND_SECONDS` | `15` | Separación mínima entre rondas |
| `LINE_INFERENCE_MAX_SKEW_MS` | `30000` | Desfase máximo entre recepciones |

## Generación de horarios

Detalle en [política estática](static-efficiency.md#política-estática) y [plantillas](templates.md).

| Variable | Por defecto | Función |
| --- | --- | --- |
| `LINE_STATIC_MODE` | `incremental` en Compose | `incremental`, `exact` o `template` |
| `LINE_TEMPLATE_MODEL` | Vacío | Modelo local; obligatorio con `template` |
| `LINE_REFRESH_INTERVAL_DAYS` | `7` | Rotación de las llegadas |
| `LINE_SNAPSHOT_REUSE_SECONDS` | `604800` | Antigüedad máxima de las llegadas reutilizadas |
| `LINE_LIST_REFRESH_MODE` | `rolling` | `rolling` o `all` |
| `LINE_LIST_REFRESH_INTERVAL_DAYS` | `7` | Rotación de las listas de viajes |
| `LINE_LIST_REUSE_SECONDS` | El intervalo de listas | Antigüedad máxima de las listas reutilizadas |
| `LINE_LIST_EXTRA_REFRESH_PER_ROUTE` | `3` | Listas adicionales por variante al detectar cambios |

Compose no pasa al contenedor las siguientes, pensadas para ejecutar el generador directamente:

| Variable | Por defecto | Función |
| --- | --- | --- |
| `LINE_TEMPLATE_MODE` | `exact` | Solo se usa si no se define `LINE_STATIC_MODE` |
| `LINE_TOPOLOGY_CACHE_SECONDS` | `3600` | Vigencia de la topología en disco |
| `LINE_SOURCE_CACHE_DIR` | `.source-cache` en los datos | Directorio de esa caché |
| `LINE_PRUNE_MIN_AGE_SECONDS` | `3600` | Antigüedad mínima para borrar generaciones anteriores |

## Opciones experimentales

Desactivadas por defecto. Lea la sección correspondiente antes de activarlas.

| Variable | Por defecto | Función |
| --- | --- | --- |
| `LINE_DEMAND_LINK_MODE` | `disabled` | [Viajes enlazados bajo demanda](realtime.md#gtfs-rt-experimental-solo-con-viajes-enlazados-bajo-demanda) |
| `LINE_CROSS_DATE_REUSE_ENABLED` | `false` | [Reutilización entre fechas](static-efficiency.md#política-estática) |
| `LINE_CROSS_DATE_MAX_AGE_SECONDS`, `LINE_CROSS_DATE_LIST_CACHE_MAX_AGE_SECONDS`, `LINE_CROSS_DATE_MAX_LEAD_DAYS` | Sin valor | Límites de esa reutilización; si falta alguno, queda desactivada |
| `LINE_STATIC_CHECKPOINT_ENABLED` | `false` | [Puntos de control exactos](static-efficiency.md#puntos-de-control-exactos-experimental-desactivado-por-defecto) |
| `LINE_STATIC_SOURCE_NAMESPACE` | Vacío | Identifica el origen; obligatorio con puntos de control en Compose |
| `LINE_STATIC_DATE_WORK_ENABLED` | `false` | [Trabajo por fechas](static-efficiency.md#trabajo-por-fechas-y-ensamblado-local-experimental-no-es-un-planificador-desatendido) |
| `LINE_STATIC_EDF_ENABLED` | `false` | [Coordinación EDF](static-efficiency.md#coordinación-edf-con-cohorte-común-experimental-no-activada) |
| `LINE_STATIC_EDF_TOPOLOGY_NIGHT_CACHE_ENABLED` | `false` | Caché nocturna de topología de EDF |
| `ORIGIN_STATIC_RATE_ENABLED` | `false` | En modo `rate`, permite que la generación de horarios use el [presupuesto compartido](realtime.md#limitador-opcional-por-tasa-sostenida-sin-corte-diario) con el tiempo real |
| `ORIGIN_STATIC_RATE_START_HOUR`, `ORIGIN_STATIC_RATE_END_HOUR` | `0`, `6` | Ventana horaria de esas consultas |
| `LINE_STATIC_EDF_ADAPTIVE_ENABLED` | `false` | [Horario adaptativo](static-efficiency.md#horario-adaptativo-de-madrid-opcional-desactivado-por-defecto) |
| `LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY`, `LINE_STATIC_EDF_ADAPTIVE_NOT_BEFORE`, `LINE_STATIC_EDF_RECOVERY_DATE` | Vacío | Identidad, fecha de inicio y recuperación del horario adaptativo |
