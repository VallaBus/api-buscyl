# API Buscyl

Una API independiente y no oficial para consultar y reutilizar datos del transporte público de Castilla y León (Buscyl).

El servicio funciona como una caché entre las aplicaciones y el proveedor de datos. Permite consultar líneas, paradas, recorridos, horarios y datos en tiempo real cuando están disponibles, sin que cada aplicación tenga que consultar directamente al origen. También permite generar archivos GTFS y GTFS Realtime para las líneas que se elijan.

## Cómo ponerla en marcha

Necesitas Docker y Docker Compose.

```sh
git clone https://github.com/VallaBus/api-buscyl.git
cd api-buscyl
cp .env.example .env
docker compose up --build -d
```

La API estará disponible en `http://localhost:3102`. Puedes comprobar que el servicio está en funcionamiento:

```sh
curl http://localhost:3102/v1/health
```

Puedes consultar la API directamente, sin configurar un proxy. Respeta las condiciones del proveedor y los límites de consultas. Sin una selección de líneas no se ejecuta ningún trabajador en segundo plano.

### Antes de publicarla en Internet

Por defecto la API solo es accesible desde el propio equipo (`BIND_ADDRESS=127.0.0.1`) y no pide autenticación. Cualquiera que pueda acceder a ella puede gastar el presupuesto diario de consultas al proveedor y dejar sin servicio al resto. Si la expones, hazlo detrás de un proxy inverso con control de acceso y límite de peticiones, y configura `LINE_RT_DEMAND_TOKEN` para proteger las solicitudes de tiempo real.

### Seleccionar líneas para GTFS

La única configuración necesaria para activar la actualización y exportación automática es elegir las líneas en `.env`. Consulta `/v1/lines` para encontrar sus UUID; por ejemplo, busca las líneas metropolitanas de Valladolid y copia los identificadores que te interesen:

```dotenv
LINE_SELECTION=["00000000-0000-4000-8000-000000000001"]
```

El UUID anterior es sintético; sustitúyelo por los identificadores reales. También se admite `LINE_SELECTION=all` para procesar todas las líneas explícitamente. Esta opción puede tardar mucho, dado el presupuesto diario; no garantiza un agregado completo diario y puede necesitar una preparación prolongada. Recomendamos empezar por una selección acotada.

Consulta la [guía de configuración](docs/reference.md#configuración-del-acceso) para límites, proxy opcional y otras opciones.

## Cómo usarla

| Ruta | Qué devuelve |
| --- | --- |
| `/v1/lines` | Líneas |
| `/v1/stops` | Paradas |
| `/v1/routes` | Recorridos |
| `/v1/estimations?routePointAppId=…` | Próximas llegadas |
| `/v1/gtfs/aggregate/gtfs-static.zip` | Horarios y recorridos en formato GTFS |
| `/v1/gtfs/aggregate/vehicle-positions` | Posiciones disponibles en GTFS Realtime |

Los archivos GTFS solo están disponibles tras configurar y generar los datos. Con una selección publicada, el tiempo real funciona bajo demanda: una aplicación indica qué parada o línea interesa y obtiene la caché inmediatamente, con actualización asíncrona solo si hace falta. No se consulta el origen periódicamente cuando nadie solicita datos. Las lecturas GTFS-RT reutilizan los datos materializados; las posiciones sin asociación no identifican un viaje. La consulta directa por parada sigue disponible. Consulte [tiempo real bajo demanda](docs/realtime.md#tiempo-real-bajo-demanda).

## Documentación

- [Configuración y referencia de la API](docs/reference.md): parámetros, endpoints y exportación GTFS.
- [Índice de configuración](docs/configuration.md): todas las variables y sus valores por defecto.
- [Disponibilidad y caché](docs/operational-availability.md).
- [Actualización de horarios](docs/static-efficiency.md) y [tiempo real](docs/realtime.md).

## Licencia

[AGPL-3.0-only](LICENSE). Proyecto no oficial; los datos del proveedor están sujetos a sus propias condiciones de uso.
