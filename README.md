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

Por defecto, las consultas al origen y la generación automática están desactivadas. Para obtener datos, configura el acceso autorizado y los límites de consultas en `.env`. Si quieres exportar GTFS, añade tu catálogo de líneas en `config/catalog.json` y habilita la generación. Consulta la [guía de configuración](docs/reference.md#configuración-del-acceso).

## Cómo usarla

| Ruta | Qué devuelve |
| --- | --- |
| `/v1/lines` | Líneas |
| `/v1/stops` | Paradas |
| `/v1/routes` | Recorridos |
| `/v1/estimations?routePointAppId=…` | Próximas llegadas |
| `/v1/gtfs/aggregate/gtfs-static.zip` | Horarios y recorridos en formato GTFS |
| `/v1/gtfs/aggregate/vehicle-positions` | Posiciones disponibles en GTFS Realtime |

Los archivos GTFS solo están disponibles tras configurar y generar los datos. El tiempo real es opcional y su cobertura depende del origen.

## Documentación

- [Configuración y referencia de la API](docs/reference.md): parámetros, endpoints y exportación GTFS.
- [Disponibilidad y caché](docs/operational-availability.md).
- [Actualización de horarios](docs/static-efficiency.md) y [tiempo real](docs/realtime.md).

## Licencia

[AGPL-3.0-only](LICENSE). Proyecto no oficial; los datos del proveedor están sujetos a sus propias condiciones de uso.
