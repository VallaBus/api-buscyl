# Dependencias y licencias

Las dependencias se instalan desde los registros correspondientes mediante `npm ci`, con versiones fijadas en `package-lock.json`. No se incluyen sus paquetes ni su código fuente en este repositorio.

Dependencias directas:
- [gtfs-realtime-bindings (MobilityData)](https://github.com/MobilityData/gtfs-realtime-bindings): [Apache License 2.0](https://github.com/MobilityData/gtfs-realtime-bindings/blob/master/LICENSE).
- [socks-proxy-agent](https://github.com/TooTallNate/proxy-agents): MIT (según los metadatos de la versión fijada).

Solo para desarrollo, fuera de la imagen de Docker: [ESLint](https://github.com/eslint/eslint) (con `@eslint/js`), [Prettier](https://github.com/prettier/prettier) y [globals](https://github.com/sindresorhus/globals), todos MIT.

Las dependencias transitivas tienen sus propias licencias, identificadas por los metadatos del gestor de paquetes cuando se proporcionan. En particular hay licencias MIT, ISC, Apache-2.0, BSD-2-Clause, BSD-3-Clause, Python-2.0, BlueOak-1.0.0 y Unlicense. Conserve los avisos y textos de licencia de cada paquete cuando redistribuya dependencias o imágenes; verifique las obligaciones de la distribución concreta.

El sistema base de Docker, Node.js y Python se distribuyen con sus respectivas condiciones. La AGPL de este proyecto no sustituye las condiciones de datos, servicios externos ni marcas.
