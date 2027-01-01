# Reutilización de viajes estáticos y presupuesto del origen

## Política estática

`LINE_STATIC_MODE=exact` sigue siendo el control exacto. El modo `incremental` mantiene la comprobación rotatoria de listas y la reutilización dentro de la misma fecha. La reutilización entre fechas es opcional, se activa con `LINE_CROSS_DATE_REUSE_ENABLED=true` y solo se aplica a `incremental`. El modo de plantillas es independiente.

La reutilización entre fechas exige dos fechas de servicio observadas de forma independiente en las que coincidan la identidad oficial del viaje, la variante, la plantilla, la duración en UTC, la interpretación de la hora local y la topología. La huella de topología incluye los metadatos de la variante, de sus paradas y de las paradas en general, y la geometría. Si faltan los metadatos de paradas de la variante o no se reconocen, la reutilización se desactiva para ella. La lista oficial de viajes de la fecha de destino debe haberse comprobado durante la pasada o ser admisible expresamente por la antigüedad de su recepción física. Una lista en caché solo es admisible si esa antigüedad no supera `LINE_CROSS_DATE_LIST_CACHE_MAX_AGE_SECONDS`, cero por defecto. `cache:fresh` indica que sigue dentro del TTL y nunca renueva la recepción.

`LINE_CROSS_DATE_MAX_AGE_SECONDS` limita la antigüedad de la evidencia y `LINE_CROSS_DATE_MAX_LEAD_DAYS`, los días posteriores al inicio del servicio en los que se admite la reutilización; esto acota el coste de comprobar listas lejanas en la pasada siguiente. Las tres variables deben configurarse expresamente: si falta alguna, la reutilización entre fechas queda desactivada.

Las observaciones exactas conservan su hora de recepción original. Las llegadas derivadas nunca alimentan el índice ni la semilla exacta de la misma fecha. El manifiesto contiene la identidad de origen, las fechas de origen, las horas de recepción, el día de auditoría previsto, las referencias derivadas y las métricas. En los límites del día de servicio, las horas locales ambiguas y los cambios de offset se recurre a la consulta exacta. Una auditoría pendiente exige una recepción física nueva durante la pasada; no basta una respuesta en caché anterior. Si no hay evidencia nueva, la generación falla.

Una discrepancia pone en cuarentena la identidad y la huella de topología en el archivo persistente de cuarentena de la línea. Las filas derivadas antes con esa clave se consultan de forma exacta antes de validar y publicar. Si la reparación falla, se conserva la generación anterior. La cuarentena sobrevive a una generación fallida y a un reinicio. Solo debe restablecerse tras una revisión expresa del operador, con el servicio detenido, conservando la evidencia y anotando el motivo. Una huella distinta crea una clave aparte.

La comprobación rotatoria de listas solo detecta un cambio lejano de horario en el siguiente refresco programado. Las auditorías exactas cubren las claves observadas y no garantizan que los horarios no cambien en el futuro. Antes de cambiar el agregado sigue siendo obligatoria la validación completa.

## Presupuesto del origen

Revise estas cuatro variables antes de permitir tráfico hacia el origen. Si se omiten, se aplican valores finitos y conservadores.

- `ORIGIN_DAILY_MAX_REQUESTS`
- `ORIGIN_STATIC_DAILY_MAX_REQUESTS`
- `ORIGIN_REALTIME_DAILY_MAX_REQUESTS`
- `ORIGIN_MIN_INTERVAL_MS`

Los valores por defecto son 5.000 consultas en total, 3.000 estáticas y 2.000 de tiempo real por día de Madrid (no es una cuota del proveedor), una consulta por segundo y concurrencia 1. Un cero explícito restringe el presupuesto correspondiente; una variable omitida o vacía usa el valor por defecto. La clase estática incluye las consultas de horarios; la de tiempo real, las posiciones, las estimaciones y las incidencias. La clasificación depende del endpoint. El tráfico estático no puede gastar lo que sobre del presupuesto de tiempo real. Se aplican a la vez el límite total y los de cada clase. Los aciertos de caché y las solicitudes agrupadas no consumen reservas adicionales; los intentos de transporte fallidos sí consumen una.

`ORIGIN_MAX_CONCURRENT` vale 1 por defecto, con un máximo de 16. `ORIGIN_FAILURE_THRESHOLD` vale 3 y `ORIGIN_FAILURE_BACKOFF_MS`, 30000. Son ajustes del cortacircuitos, no cuotas diarias de producción. El registro se guarda en `LINE_DATA_DIR`, en un volumen POSIX persistente con soporte para flock, renombrado atómico y fsync. Un bloqueo del kernel permite una sola autoridad de origen por volumen. Una segunda autoridad, un registro corrupto o un almacenamiento no disponible fallan de forma cerrada. Conserve el registro entre reinicios. El proceso auxiliar de Python que mantiene el bloqueo lo libera por EOF al terminar el servicio.

Las reservas se guardan antes de iniciar el transporte, y una caída no las devuelve. El día cambia a medianoche en Europe/Madrid, también con los cambios de hora. Cuando se agota el presupuesto local, la respuesta es HTTP 503 con `X-Origin-Budget: exhausted` y `X-Origin-Reset`. El planificador se detiene hasta el reinicio de cuota, incluso con `--force`. La pausa del cortacircuitos también es un 503 local. Un 429 del origen respeta `Retry-After` y guarda una pausa compartida. Un 401 o 403 del origen bloquea el transporte posterior hasta que lo revise el operador. El proxy autorizado es opcional; si está configurado, no se recurre al acceso directo cuando falla.

El endpoint de estado muestra el día de referencia, los recuentos, los límites, la capacidad restante y la pausa. Si la autoridad no está configurada o no está disponible, se indica así. Una vez resuelto un bloqueo de acceso o una configuración no válida, detenga el servicio, revise el registro y la marca de bloqueo del planificador, y borre solo el estado de bloqueo, bajo control del operador. Conserve los contadores del día y el archivo de bloqueo del registro. No borre nunca el registro para reintentar una cuota.

## Verificación sin conexión

Ejecute las pruebas con Node 24 y Python 3 con zoneinfo en Linux AMD64, con la red desactivada. Valide cualquier optimización experimental contra una referencia de horarios exacta, autorizada y obtenida de forma independiente. Compare las filas y cabeceras completas de los GTFS, incluido el número de duplicados. Use las mismas listas de entrada, antigüedades de recepción y políticas de TTL en la prueba de control y en la candidata. Una reducción de consultas simuladas al origen no mide el tráfico ni el tiempo de ejecución reales. Mantenga desactivada la reutilización entre fechas salvo que la comparación demuestre que es correcta y aporta un beneficio sostenido.

Guarde las capturas del origen y los registros fuera de este repositorio.

### Expulsión de respuestas caducadas

Cuando la caché HTTP se llena, se descarta primero una respuesta que ya no puede servirse ni durante un fallo transitorio. Si no la hay, se descarta la menos utilizada recientemente. A la edad exacta del TTL más `STALE_MAX_MS` la respuesta todavía sirve de respaldo. Una lectura nunca renueva su fecha de recepción.

Para medir este cambio, use dos copias del repositorio con sus dependencias instaladas. Desde la copia modificada, asigne a `original` la ruta absoluta de la otra copia y ejecute con la red externa desactivada, dejando solo la interfaz local. El simulador lee el servicio y el generador del directorio de trabajo.

```sh
sim="$PWD/simulation/cache-eviction.mjs"
for fecha in 2026-03-26 2026-10-22; do
  datos=$(mktemp -d)
  (cd "$original" && node "$sim" "$datos/reference" exact "$fecha")
  (cd "$original" && node "$sim" "$datos/base" incremental "$fecha")
  node "$sim" "$datos/installed" incremental "$fecha"
  python3 simulation/check-cache-eviction.py "$datos"
done
```

Cada día se precargan seis respuestas de topología y 494 estimaciones. Tras 76 segundos llegan seis consultas nuevas. Las estimaciones anteriores ya no sirven y la topología sigue vigente. La referencia exacta se genera sin esa precarga. Se comparan las ocho ventanas de 31 días, sus tablas GTFS completas y las instantáneas diarias. Entre las dos ejecuciones incrementales se comprueban también los metadatos y las horas de recepción de listas y llegadas. El tráfico se mide con un transporte sintético. El ahorro depende de que haya entradas caducadas al llenarse la caché.

## Puntos de control exactos (experimental, desactivado por defecto)

`LINE_STATIC_CHECKPOINT_ENABLED=true` es un complemento experimental y opcional de `LINE_STATIC_MODE=incremental`. No puede combinarse con la reutilización entre fechas ni con plantillas, y exige TTL positivos para las recepciones de listas y llegadas. Guarda cada respuesta exacta y validada de listas y llegadas, con su recepción original, en un directorio `.exact-checkpoints-v1` por línea.

La identidad de las llegadas incluye el registro oficial completo del viaje, la fecha de servicio y la huella de operador, línea y geometría. Se comprueban de forma independiente los metadatos de las paradas usadas y la coherencia exacta de viaje, calendario, orden y hora; si ya está disponible, también la secuencia oficial de paradas de la variante, sin consultas adicionales. Un refresco obligatorio diario o rotatorio solo puede reutilizar un punto de control del mismo día de Madrid. No se reutilizan registros con evidencia ausente, caducada, futura o no válida.

El almacenamiento está acotado por línea y en el conjunto local (512 MiB y 100.000 registros confirmados), y conserva el horizonte exacto de fechas solicitado más el día de servicio anterior. Un bloqueo en conflicto, cambios de contexto, una caché corrupta o una caché llena solo reducen la reutilización; no impiden una generación normal válida. Si cambia de origen, defina un `LINE_STATIC_SOURCE_NAMESPACE` distinto y no secreto, porque la URL del servicio local no identifica por sí sola el origen; no incluya credenciales en esa clave.

Los puntos de control nunca se publican: la autoridad de publicación sigue siendo la generación GTFS completa y validada, con su puntero atómico. Agotar el presupuesto o fallar una generación no elimina las recepciones ya aceptadas. El registro del origen sigue controlando cada consulta real, y un reinicio no pone sus recuentos a cero.

Esta opción reduce hoy el trabajo repetido tras una interrupción. No implementa una cola global de refrescos por plazos ni cambia la condición de que el agregado exija el día completo y todas las líneas. No es una recomendación para dejar un planificador estático desatendido con un límite diario pequeño. Siguen vigentes los límites físicos, el refresco exacto del día actual, el TTL rotatorio de las recepciones y todas las validaciones de publicación. No la active en producción sin validar aparte la carga y la cobertura, y sin autorización.

### Trabajo por fechas y ensamblado local (experimental; no es un planificador desatendido)

Con `LINE_STATIC_DATE_WORK_ENABLED=true`, `LINE_STATIC_CHECKPOINT_ENABLED=true` y `LINE_STATIC_MODE=incremental` definidos expresamente, y sin reutilización entre fechas, `generate-line.py --collect-date YYYY-MM-DD` recopila una fecha respecto al horizonte de `--start-date` y `--days`, que no cambia. Solo escribe trabajo por fecha privado, completo y protegido por suma de verificación, junto con su contexto de topología y las horas exactas de recepción de listas y detalles; no cambia el puntero de la línea.

Se mantienen la política de recepciones exactas de siete días y los refrescos obligatorios de las fechas actuales y próximas. Con un origen alternativo, el espacio de nombres debe ser distinto, y el servicio local y su caché deben reiniciarse al cambiarlo. El trabajo por fechas no reutiliza recepciones ya publicadas si `dateWork.sourceNamespace` no coincide exactamente; los datos anteriores sin ámbito no se reetiquetan como prueba. La caché de topología en disco también se separa por espacio de nombres. Puede requerir trabajo exacto inicial; mientras tanto, la generación publicada no se toca. El trabajo por fechas tiene su propio almacenamiento acotado (512 MiB, 20.000 documentos confirmados y 16 MiB por documento). Un cambio de contexto invalida las fechas preparadas, no la última generación publicada válida.

`generate-line.py --assemble-dates`, con el mismo horizonte exacto y el mismo espacio de nombres, trabaja solo con documentos locales, aunque la fuente HTTP local no esté disponible. Rechaza recepciones ausentes, corruptas, caducadas o que no coincidan, cambios de contexto, metadatos de paradas incoherentes y un horizonte más corto que el existente. Conserva el día de servicio anterior cuando los viajes exactos preparados cruzan la medianoche; si la cobertura publicada demuestra que hubo servicio nocturno el día anterior y falta su evidencia, se niega a continuar en lugar de descartarlo.

Todas las fechas solicitadas deben estar completas, incluidos los días sin servicio consultados expresamente, y se validan todas las tablas GTFS antes del cambio atómico y persistente del puntero. Repetir la operación con el mismo resumen de entrada y el mismo hash del ZIP no tiene efecto. El ensamblado no consulta el origen, tampoco si falla. Esto no es todavía un planificador EDF global ni demuestra que todas las líneas seleccionadas puedan refrescarse con una tasa o ventana dadas. No active actualizaciones desatendidas en producción hasta que se haya implementado y verificado el coordinador global con límite de tasa.

### Coordinación EDF con cohorte común (experimental, no activada)

`LINE_STATIC_EDF_ENABLED=true` es una opción distinta del trabajo por fechas. El coordinador experimental es `python3 feeds/static-deadline-scheduler.py` (`--once` ejecuta una sola pasada). No envía trabajo si no hay una autoridad local de tasa compartida con el carril estático activado expresamente. Cuando se activa, sustituye al planificador de líneas anterior; el planificador predeterminado no cambia. Use HTTP local exacto (`LINE_SOURCE_URL`), sin redirecciones ni proxy en ese tramo local. El transporte hacia el origen conserva, si procede, su proxy externo. Los archivos de trabajo y el diario de ejecución no son feeds de datos.

El coordinador fija el intervalo común completo de días de Madrid, lee recepciones reales, prioriza el servicio próximo y después los cambios confirmados y los vencimientos, y nunca da una fecha por completa solo porque un proceso haya terminado bien. La promoción opcional de más variantes y fechas tiene un límite persistente por día de Madrid y topología. Si falta evidencia nocturna del día anterior, o si la evidencia está incompleta, caducada, es incoherente o no exportable (una línea completamente vacía), se conserva el agregado anterior. No se inventa servicio ni se acorta el agregado sin avisar.

El ensamblado local final valida cada línea completa y compara los resúmenes exactos de las recepciones y el SHA del ZIP; vuelve a comprobar la cohorte completa justo antes de actualizar el puntero atómico del agregado. Si la cohorte validada de entrada es idéntica a la del agregado anterior, no se ensambla de nuevo.

Una denegación local de admisión estática es distinta de un 429 real del proveedor. El proceso solo espera dentro de la ventana autorizada expresamente; en otro caso aplaza el trabajo sin anotar una pausa del proveedor. Los límites y bloqueos reales del proveedor conservan el comportamiento de la autoridad compartida. Esta autoridad opcional usa los mismos depósitos persistentes por minuto y por hora; el carril estático reserva dos tokens en ambos y nunca espera por detrás del transporte normal o auxiliar. Los intentos estáticos físicos son telemetría, no una cuota diaria aparte, y no hay un depósito independiente. En Compose, defina expresamente un `LINE_STATIC_SOURCE_NAMESPACE` opaco y estable, también con el origen predeterminado, porque Compose siempre define `ORIGIN_URL`. Mantenga desactivadas todas las opciones hasta validar el experimento completo.

El experimento requiere un catálogo local fijo y explícito; la resolución dinámica de `LINE_SELECTION` sigue en el planificador existente. Con `LINE_AGGREGATE_ENABLED=false`, EDF también espera a la cohorte común completa antes de ensamblar cada línea, no crea ni actualiza un agregado y no consulta los metadatos de municipios. Esto difiere del refresco independiente por línea del planificador anterior. Con los metadatos del agregado activados, sus recepciones verificadas se preparan con la misma autoridad local de tasa (solo caché fuera de la ventana estática). El archivo complementario se genera y se verifica con el SHA del nuevo ZIP inmutable antes de promover el puntero; si los metadatos están incompletos, se conservan el agregado anterior y sus etiquetas. Cuando el extremo lejano de una ventana móvil está vacío en varias líneas seleccionadas, se trata como horizonte no demostrado y no se inventa servicio futuro.

`LINE_STATIC_EDF_TOPOLOGY_NIGHT_CACHE_ENABLED=true`, opcional, usa recepciones exactas de topología y geometría, vinculadas al espacio de nombres, durante un máximo de seis horas dentro del mismo día de servicio de Madrid, en lugar de una hora. Los cambios que solo afecten a la geometría pueden detectarse en el siguiente periodo de caché y no de inmediato. El archivo opcional de municipios siempre usa recepciones propias de una hora como máximo y lecturas solo de caché fuera de la ventana autorizada.

Las contradicciones verificadas del origen se conservan por variante, fecha exacta de servicio y viaje, también al cruzar la medianoche: las recepciones de horario y topología afectadas deben ser realmente más recientes, y los documentos antiguos no pueden promoverse. Otros documentos con fecha solo vuelven a la cola si cambia la evidencia real de paradas usadas, variante o geometría. No se rejuvenecen horas de recepción, no se accede directamente al origen y no se añaden consultas periódicas. Si se desactiva este modo con contradicciones pendientes, se conserva el agregado anterior hasta que se resuelvan.

### Horario adaptativo de Madrid (opcional, desactivado por defecto)

Defina `LINE_STATIC_EDF_ADAPTIVE_ENABLED=true` solo con un catálogo fijo y explícito, EDF incremental exacto, un agregado completo de 31 días y la autoridad de tasa compartida con `ORIGIN_STATIC_RATE_START_HOUR=0` y `ORIGIN_STATIC_RATE_END_HOUR=10`. Tanto el planificador como la autoridad física exigen que `LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY` coincida exactamente. Calcúlela con `python3 feeds/static-deadline-scheduler.py --policy-identity`, con el mismo catálogo, espacio de nombres y opciones; ese comando no consulta el origen. Los cambios de selección, espacio de nombres, política o metadatos requieren la revisión del operador; nunca reinician en silencio el arranque inicial. `LINE_STATIC_EDF_ADAPTIVE_NOT_BEFORE=YYYY-MM-DD`, opcional, impide consultar el origen antes de esa fecha.

El arranque inicial trabaja de 00:00 a 10:00 hasta que se confirman un agregado completo y verificado de 31 días y, si está activado, el archivo de metadatos. Un testigo persistente vinculado a la identidad evita que un reinicio o un cambio de día en Madrid concedan otro arranque. Si el puntero se confirmó justo antes de interrumpirse la escritura del estado, puede adoptarse el agregado actual con esa identidad exacta, tras verificar el SHA, las líneas, el horizonte y los metadatos. No se aceptan recepciones antiguas o sin ámbito, ni éxitos parciales.

Después del arranque, la ventana ordinaria es de 00:00 a 06:00. Solo se amplía hasta las 08:00 si hay trabajo por fechas realmente elegible o metadatos obligatorios para una cohorte lista. La falta de evidencia sin trabajo elegible, un bloqueo o pausa del proveedor o una cohorte terminada no conceden otro permiso. `LINE_STATIC_EDF_RECOVERY_DATE=YYYY-MM-DD`, autorizada por separado, permite trabajo exacto de recuperación de 08:00 a 10:00 en esa única fecha de Madrid; no está definida por defecto. No hay recuperación automática hasta las 10:00.

El planificador escribe un permiso local breve, con suma de verificación, solo mientras se ejecuta un proceso exacto o una operación obligatoria de metadatos; lo renueva periódicamente de forma acotada y lo cierra al terminar. Antes de cada envío estático real, la autoridad física comprueba de forma independiente la identidad configurada, el estado de la prueba, el día de Madrid, la fase y su final, la antigüedad del permiso, la pausa del proveedor, los tokens compartidos por minuto y hora y el intervalo mínimo. Un permiso ausente, corrupto o caducado deniega la admisión local, pero no crea una pausa del proveedor. No se añade otro depósito, cuota diaria ni proxy.

El tiempo real normal y el auxiliar conservan mayor prioridad. No puede iniciarse ninguna consulta después de la hora límite autorizada, y una reserva interrumpida en ese momento no se devuelve. El ensamblado y la validación locales pueden terminar sin tráfico hacia el origen; el agregado válido anterior y los metadatos vinculados a su SHA siguen disponibles hasta que se verifique un sustituto completo.
