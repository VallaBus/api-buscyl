# Generación estática por plantillas

El modo predeterminado es `LINE_TEMPLATE_MODE=exact` con reutilización incremental de llegadas exactas. Consulta la lista oficial de viajes por recorrido y fecha según la planificación rotatoria de listas; solo reutiliza llegadas exactas verificables de la misma expedición y fecha. El modo opcional `validated` requiere `LINE_TEMPLATE_MODEL`, una ruta a un modelo local construido exclusivamente con instantáneas exactas. No se habilita automáticamente. `LINE_TEMPLATE_MODE` solo se usa si `LINE_STATIC_MODE` no está definida; Compose la define siempre, así que con Compose use `LINE_STATIC_MODE=template`.

## Preparación y evaluación

```sh
python3 feeds/audit-templates.py SNAPSHOT_ROOT
python3 feeds/template_patterns.py SNAPSHOT_ROOT --train-until 2030-01-12 --test-from 2030-01-22 --model-out /ruta/local/model.json
```

Las fechas son ejemplos. El primer límite separa entrenamiento y validación. El segundo reserva fechas posteriores para una prueba independiente. El modelo acepta grupos presentes en al menos dos fechas de entrenamiento y una de validación, con secuencia de paradas, orden, desplazamientos UTC y topología concordantes. Se rechazan cruces de medianoche, cambios de offset y registros sin zona horaria. El informe compara todas las tablas GTFS del período de prueba con la referencia exacta. Sin `--test-from`, la evaluación usa también las fechas de selección y carece de una prueba independiente. El modelo y las instantáneas deben mantenerse fuera del repositorio.

## Funcionamiento

En cada fecha se consulta siempre la lista de viajes. La clave incluye línea, recorrido, plantilla y duración exacta. Para un grupo conocido se consultan dos expediciones oficiales distintas cuando existen, seleccionadas de forma determinista por fecha. Ambas deben coincidir exactamente con el patrón y la topología. Si una falla, se consultan todas las expediciones del grupo y se recuperan también las previamente reconstruidas dentro de la generación antes de exportar. Los grupos desconocidos y los cruces de fecha se consultan completos. La cuarentena se conserva para el mismo modelo y línea, incluso si cambia la topología. Un fallo de consulta impide publicar una generación incompleta.

El manifiesto registra consultas de llegadas, muestras, consultas evitadas, reparaciones y cuarentenas. `netRequestsSaved` descuenta reparaciones de fechas reutilizadas. En modo validado se vuelven a consultar las listas y las muestras de cada fecha en cada generación. La reutilización incremental de llegadas futuras por TTL se aplica al modo exacto. `LINE_STATIC_MODE=exact` fuerza todas las consultas de llegadas; `LINE_STATIC_MODE=incremental` permite reutilización exacta. Los servicios de origen pueden aplicar su propia caché. La validación empírica no ofrece garantía contractual. Una variación que afecte solo a expediciones no muestreadas puede pasar inadvertida. Mantenga el modo exacto hasta aprobar expresamente la evaluación independiente y la política de riesgo.

La interfaz observada ofrece llegadas por expedición y fecha. El parámetro de parada figura como posibilidad en el inventario local, sin evidencia suficiente de equivalencia ni cobertura colectiva. No se presupone una operación por rango o lote.

## Actualización incremental diaria y siembra de datos existentes

- Se consulta cada lista de expediciones según la política descrita abajo. Un viaje nuevo o modificado (identificador, recorrido, plantilla, hora inicial/final u otro atributo del registro oficial) se consulta exactamente. Los viajes desaparecidos no se exportan una vez detectados mediante una consulta oficial.
- Para un viaje sin cambios, se comprueba la misma fecha, línea, operador, conjunto de recorridos, geometría del recorrido y datos actuales de todas las paradas usadas. Cambios en paradas ajenas no invalidan la línea.
- Se consultan exactamente todas las llegadas de hoy, las fechas nuevas y las de auditoría rotatoria (`LINE_REFRESH_INTERVAL_DAYS`, 7 por defecto). `LINE_SNAPSHOT_REUSE_SECONDS` limita la antigüedad admitida; por defecto equivale al intervalo de auditoría. Los cambios internos de llegadas que no se reflejen en el listado oficial pueden tardar hasta ese intervalo en detectarse. Para consultar todos los detalles en cada ejecución, use `LINE_STATIC_MODE=exact` o `LINE_SNAPSHOT_REUSE_SECONDS=0`.
- Una semilla de una generación exacta anterior sin fingerprint puede reutilizarse si conserva las instantáneas, los metadatos comprobables y `fetchedAt` real. No se asigna ninguna fecha a un dato histórico sin evidencia. El manifiesto actual registra `arrivalFetchedAt` por expedición tomando el `meta.receivedAt` de la API; las llegadas reutilizadas conservan la fecha original y un dato sin fecha de recepción no se reutiliza. No se trasladan llegadas reconstruidas por plantillas al modo incremental exacto.
- `incrementalMetrics` registra consultas a listas, consultas exactas de llegadas, llegadas exactas reutilizadas y las procedentes de semilla legada. Si falla una lista o consulta necesaria, se conserva íntegra la generación anterior; nunca se publica un horizonte parcial.

## Actualización rotatoria de listas

`LINE_LIST_REFRESH_MODE=rolling` (predeterminado) vuelve a comprobar todas las listas de hoy, mañana, pasado mañana, la última fecha y las fechas de auditoría rotatoria. `LINE_LIST_REFRESH_INTERVAL_DAYS` (1–7, predeterminado 7) y `LINE_LIST_REUSE_SECONDS` (no superior al intervalo, predeterminado 604800) limitan la edad física de la recepción de cada lista. Con calendario estable son ocho consultas de lista por recorrido en un horizonte de 31 días. Dependencias de auditoría exacta o caducidad pueden exigir más. El modo `all` consulta las 31 listas diariamente; `LINE_STATIC_MODE=exact` y el modo por plantillas siempre usan `all`.

La lista se reutiliza solo con instantánea exacta, identidad y metadatos compatibles, geometría y paradas usadas verificadas, y evidencia real de fecha de recepción (`listFetchedAt` o `fetchedAt` legado exacto). Se conserva esa recepción; no se renueva por haber copiado la lista. Las listas antiguas sin esa evidencia se consultan. Un cambio comprobado en una lista prioriza hasta `LINE_LIST_EXTRA_REFRESH_PER_ROUTE` (0–7; predeterminado 3) comprobaciones adicionales de fechas posteriores para ese recorrido, sin forzar otros recorridos. No asegura detección instantánea de un cambio en fechas lejanas: sin otras señales, pueden transcurrir hasta siete días; cerca del servicio se verifica diariamente. Las auditorías de llegadas exactas, comprobación de topología y mantenimiento de la última generación válida no cambian.
