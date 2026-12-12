# Fase 3 de SongBox · Rendimiento y estabilidad

Pruebas locales del 12 de diciembre de 2026. Se comparó el backend de `5e2d1db` con los cambios locales en `work/songbox-audit-2026-11-27`. El frontend quedó intacto. Los resultados describen la máquina de pruebas y no establecen la capacidad de Render, de Supabase Cloud ni del proveedor musical.

## Qué se midió

Cada ejecución levanta PostgreSQL 18.7 en dos clústeres sucesivos, PostgREST 16.6, Redis 8.0.6 por socket privado y Gunicorn 26.0.0 con dos procesos y cuatro hilos cada uno. El cliente usa cuentas sintéticas, peticiones HTTP locales y un catálogo simulado con 25 ms de espera. Los procesos abren conexiones independientes. Se descartó un ensayo inicial con dos esperas agotadas en el que se había abierto una conexión a PostgREST antes de crear los procesos.

- Hay 100 cuentas de carga, 600 canciones, 40 álbumes, 40 artistas, 12,000 votos de prueba y señales asociadas, además de los dos perfiles sintéticos del ensayo de restauración.
- Cada ruta parte de una caché de aplicación vacía, con 2,000 claves de fondo y selecciones regionales ficticias preparadas. Una primera tanda concurrente precede a cuatro tandas repetidas. Las solicitudes de los grupos de 10 y 50 alternan México y España. Con un usuario se usa México. Cada publicación escribe una reseña distinta.
- Cada corrida suma 1,525 solicitudes y verifica 305 escrituras en PostgreSQL. El escenario compartido usa la misma búsqueda y canción. El variado asigna una consulta y canción a cada usuario. Se alternó el orden entre la versión anterior y la nueva. Cada comparación usó el mismo programa de carga.
- Los tiempos son la mediana de los percentiles de cada corrida, medidos en el cliente HTTP. Un p95 de 150 ms indica que el 95 % de las solicitudes de esa tanda terminó en 150 ms o menos. Con una sola muestra los tres percentiles son iguales. Cinco pares permiten detectar tendencias, sin demostrar significación estadística.
- Los conteos de base de datos miden llamadas HTTP a PostgREST, incluidos los controles de sesión. Una función SQL puede realizar varias operaciones internas. La memoria RSS es una muestra al final de cada tanda y cuenta páginas compartidas por proceso. La prueba de RQ usa una suma sintética en la cola privada de prueba. No mide el envío real de correo.

## Resultados

En las nueve corridas finales de cada versión hubo **13,725 solicitudes por versión**, de ellas 2,745 publicaciones comprobadas en la base. Ninguna respuesta falló en estos escenarios. Las interrupciones intencionadas se ensayaron por separado. En la suite general pasaron 226 pruebas y se ejecutaron aparte las seis que requieren servicios adicionales. También pasaron Ruff y `git diff --check`.

### Mismo contenido en dos mercados

Medianas de cinco pares. Tiempo p95 en milisegundos durante la primera tanda. Cada celda compara la versión anterior con la nueva.

| Ruta | 1 usuario | 10 usuarios | 50 usuarios | Llamadas a PostgREST, tanda de 50 |
| --- | ---: | ---: | ---: | ---: |
| Inicio | 43.49 → 30.38 | 107.44 → 82.15 | 350.21 → 272.34 | 304 → 254 |
| Buscar | 35.75 → 36.56 | 98.57 → 89.85 | 174.81 → 132.22 | 154 → 103 |
| Ficha de canción | 14.68 → 15.80 | 49.41 → 42.70 | 172.50 → 158.66 | 218 → 206 |
| Rankings | 22.41 → 12.11 | 64.53 → 29.96 | 122.17 → 82.40 | 66 → 52 |
| Publicar reseña | 19.71 → 11.93 | 82.19 → 33.70 | 371.04 → 169.40 | 300 → 200 |

Con 50 usuarios, Inicio, Rankings y publicación mejoraron en los cinco pares en frío. Buscar y ficha lo hicieron en cuatro. Con un usuario, Buscar aumentó 0.81 ms y la ficha 1.12 ms en las medianas. Cada medición individual de esa tanda contiene una sola petición.

Tandas repetidas con 50 usuarios, 200 solicitudes por ruta y por corrida. Los tres tiempos de cada columna son p50 / p95 / p99 en ms.

| Ruta | Anterior | Nueva |
| --- | ---: | ---: |
| Inicio | 36.23 / 63.84 / 74.45 | 36.05 / 64.28 / 73.15 |
| Buscar | 33.06 / 55.25 / 62.38 | 29.50 / 50.26 / 58.79 |
| Ficha | 28.88 / 48.83 / 55.42 | 28.39 / 50.08 / 56.03 |
| Rankings | 27.13 / 47.89 / 51.79 | 26.69 / 48.27 / 54.78 |
| Publicar reseña | 212.22 / 369.46 / 419.99 | 76.72 / 141.60 / 161.56 |

- Hubo cero llamadas a PostgREST y al proveedor en las cuatro rutas de lectura repetidas. Las 200 publicaciones pasaron de 1,000 a 600 llamadas a PostgREST y de una mediana de 21,000 operaciones `SCAN` a cero. Son comandos individuales de exploración, no 21,000 recorridos completos.
- La primera ronda detectó retrocesos en Inicio en frío y Rankings en caliente. Se eliminó una lectura de fichas por usuario de Inicio y se agruparon dos comprobaciones de sesión. En la ronda final las diferencias de p95 en caliente para Inicio, ficha y Rankings fueron de +0.44, +1.25 y +0.38 ms. El signo varió entre pares. En Rankings hubo pares entre −4 % y +34 %. Se debe vigilar su p99 bajo latencia de Redis real.
- En la serie compartida la mediana de los máximos muestreados por corrida pasó de 175.45 a 175.57 MiB de RSS de Gunicorn y de 3.04 a 3.13 MiB de Redis. El p95 de espera de 50 trabajos sintéticos pasó de 64.75 a 68.03 ms. El ensayo no permite deducir consumo sostenido ni capacidad de una cola real.
- En el plan de Rankings sobre 12,000 votos adicionales, `EXPLAIN (ANALYZE, BUFFERS)` pasó de 14.87 a 6.54 ms de mediana y de 13,762 a 2,313 accesos a bloques ya presentes en memoria. En otra prueba aislada con 30,000 votos adicionales, 3,000 sobre una sola canción, se compararon ambas funciones en la misma base. Coincidieron los 24 resultados, incluidos orden y metadatos, para tres tipos y ocho límites. La consulta de los primeros 20 pasó de 71.14 a 46.55 ms de mediana en cinco ejecuciones de cada función.

### Consultas distintas y servidor con menos recursos

Tres pares con 50 usuarios y una consulta y canción por usuario. La búsqueda en frío hizo 50 llamadas simuladas frente a dos en la prueba compartida y su p95 pasó de 340.14 a 301.36 ms. Publicar en tandas repetidas pasó de 387.10 a 144.31 ms y mejoró en los tres pares.

**Riesgo pendiente de medición.** El p95 en frío de fichas distintas pasó de 247.77 a 268.13 ms (+8.2 %), con 350 llamadas a PostgREST en ambas versiones. Las variaciones por par fueron −36 %, +2 % y +15 %. La coordinación de lecturas agrega trabajo cuando todas las claves son distintas. Los datos no permiten atribuirle toda la diferencia. Rankings en caliente aumentó en esos tres pares, de 44.08 a 45.83 ms de mediana. Conviene contrastar estas rutas con una mezcla de tráfico realista y temporización de Redis en staging.

Una comparación adicional con un solo proceso y un hilo, en frío y con 50 usuarios, dio 715.04 → 563.42 ms en Inicio, 327.65 → 307.08 en Buscar, 331.85 → 341.62 en ficha, 161.83 → 158.87 en Rankings y 633.99 → 340.11 al publicar. Este ensayo ilustra la sensibilidad a la configuración del servidor. No se modificaron los recursos de Render.

## Correcciones comprobadas

- **Perfiles.** `songbox_profile_overlap` calcula la intersección y la unión por tipo e identificador. La puntuación sigue ponderando 55 % de favoritos, 25 % de artistas y 20 % de similitud de notas. Python conserva el redondeo y la regla de 100 para el propio perfil. Se usan todas las coincidencias para calcular el promedio. Solo viajan hasta ocho favoritos, cinco artistas y cinco parejas de calificaciones. La API sigue comprobando los bloqueos en ambos sentidos.
- **Insignias.** `songbox_badge_progress` calcula el promedio y los meses y horas de actividad en UTC con todo el historial. Los contadores de progreso de artistas, favoritos y seguidos solo necesitan llegar a los últimos umbrales, 75, 100 y 25. Si se amplían las insignias, deben actualizarse también esos límites. La antigüedad ahora se calcula con `app_users.created_at`, antes ausente del usuario de sesión. Las insignias basadas en importaciones permanecen deshabilitadas en modo público.
- **Volumen.** Con el tope de respuesta de PostgREST fijado en 1,000 filas se probaron dos cuentas con 1,100 y 1,007 calificaciones y 1,010 favoritos cada una. Las diez coincidencias de favoritos quedaban después de los primeros 1,000. Se verificaron seis votos comunes, los cinco más cercanos, una unión de 2,010 favoritos y una puntuación de 37 en ambos sentidos. El promedio del primer perfil pasó de 9 en la muestra incompleta a 8.27 con todo el historial. También se verificaron una cuenta de 1,001 y luego 10,000 votos con una sola coincidencia, su edición y su retirada. La vista previa pública selecciona 24 favoritos con orden estable y un índice por cuenta y fecha. El total se obtiene por separado.
- **Rankings.** La base sigue agregando todos los votos del tipo solicitado. La recuperación del nombre, la portada y el artista históricos pasa de todos los grupos a los primeros K resultados, con un máximo de 100. Se mantienen los desempates, el valor más reciente por campo y el catálogo alternativo. La agregación sigue creciendo con el volumen de votos. En un título con muchos votos los metadatos históricos de ese título todavía pueden requerir ordenación.
- **Caché.** Cada escritura retira las generaciones de las familias afectadas. El coste de la invalidación ordinaria depende del número de familias y evita recorrer todas las claves de Redis. Una escritura tardía solo puede poblar su generación anterior. La memoria de esas claves se libera por vencimiento. Los borrados de cuenta y moderación conservan la limpieza física. En las lecturas concurrentes se comparten datos públicos, con el estado privado aplicado después. Las comprobaciones de revocación y fecha de sesión se leen juntas en cada solicitud.
- **Reseñas e Inicio.** Al publicar se reutiliza el autor autenticado y se devuelve la fila creada. Al leer se consultan las notas solo de los autores de la página. Inicio evita consultar fichas de canciones para una selección de álbumes y artistas. Las búsquedas musicales omiten la lista de seguidos, que se conserva para la búsqueda de perfiles.
- **Fallos simulados.** El transporte HTTP local preservó 503 y 429, sin reintentos ocultos. La pausa compartida entre consultas y mercados conserva el vencimiento más largo. Los datos locales y los ya almacenados siguen disponibles. Se probaron la caducidad, los errores 403 y 404, una respuesta vacía válida, las páginas repetidas, la pérdida de PostgREST, la pérdida de Redis y la detección de trabajo atrasado. `/healthz` indica que el proceso vive y `/readyz` devuelve 503 si falla una dependencia requerida.

## Cómo repetirlo sin credenciales reales

Usa Linux, Python 3.11 o posterior con las dependencias del repositorio y los binarios de PostgreSQL con pgcrypto, Redis y PostgREST en `PATH`. Ejecuta desde la raíz del backend con un usuario sin privilegios. La carga no admite una URL de destino. Se crean roles y secretos temporales y se verifica el proceso Redis privado antes de reiniciarlo entre rutas.

```sh
export PYTHON_DOTENV_DISABLED=1
python -m scripts.rehearse_restore
python -m scripts.loadtest.checks
python -m scripts.loadtest
python -m scripts.loadtest --varied
ruff check --select F401,F821,F822,F823,F841 src tests scripts
```

El ensayo de restauración aplica las 44 migraciones, compara esquema, permisos y huellas de 31 tablas y ejecuta cinco contratos SQL antes y después de restaurar. El programa de carga imprime un JSON en la última línea. Para reproducir las comparaciones, copia únicamente `scripts/loadtest` a una extracción de `5e2d1db` y usa los mismos binarios en ambos directorios. En la versión anterior ejecuta solo las mediciones. Las pruebas de perfiles grandes necesitan la migración nueva.

## Preparado para operar

- `flask --app src.app:create_app operations-check` comprueba la base, Redis y la cola `account-mail`. Devuelve JSON y un código distinto de cero si detecta incidencias. Con `--regional` avisa cuando falta una selección o le quedan menos de dos minutos. Para observar más colas, indica todas las esperadas con `--queue account-mail --queue spotify --queue spotify-imports`. Se comprueba la señal de vida de cada trabajador, la antigüedad del primer trabajo y el registro de fallos. El límite inicial de demora es cinco minutos. El informe de moderación solo obtiene el total pendiente y la fecha del caso abierto más antiguo. El umbral operativo inicial de 24 horas se ajusta con `--report-age-hours`. Un fallo retenido en RQ seguirá apareciendo hasta su resolución o vencimiento.
- Los eventos `http_request` y `supabase_http` usan plantillas de ruta. `http_alert` señala un error 5xx o una petición de al menos 1,500 ms. `catalog_pause` indica si la pausa procede del proveedor o del presupuesto local. Se puede agregar por ruta y estado sin registrar la consulta musical, los perfiles ni el cuerpo de las reseñas.
- `CATALOG_REQUESTS_PER_MINUTE` es un límite preventivo de SongBox por instancia Redis compartida. El valor por defecto 0 deja desactivado el límite adicional. Los 429 siguen aplicando `Retry-After` en segundos con 15 s de reserva si falta o es inválido. El límite cubre las consultas al catálogo integradas en este cambio. No define la cuota contractual ni controla llamadas OAuth o de otras aplicaciones.
- [El comando regional](render-cron.md#actualizar-la-selección-regional-de-inicio) admite `--due` para renovar una selección por turno tras diez minutos de sus quince de vigencia. Un fallo mantiene la anterior hasta su vencimiento original. La configuración del programador queda fuera del repositorio.

## Pendientes antes de activar en un entorno compartido

1. Comparar el esquema de un proyecto de staging con las migraciones locales y verificar un respaldo. Aplicar allí `202612120001_bounded_ranking_reads.sql` y `202612120002_profile_metrics.sql` en ese orden antes de actualizar la API. Si falta la segunda, los endpoints de compatibilidad e insignias no pueden calcular los datos. Revisar la duración y bloqueo de escrituras al crear el índice de favoritos. Evitar versiones mixtas durante el cambio de claves. Para revertir la API se puede mantener la migración aditiva y dejar caducar las claves temporales.
2. Repetir en staging con la topología real de Gunicorn, latencia de red, Redis y límites de conexiones conocidos. Probar tráfico sostenido y arranques en frío, colas de correo, reinicio de trabajadores y datos de prueba representativos. Revisar RSS real, uso de memoria y comandos de Redis, crecimiento de claves retiradas, llamadas a la base y p95/p99 por ruta.
3. Verificar permisos y presupuesto del catálogo con el proveedor antes de programar consultas. Configurar la ejecución regional y comprobar que se renueven MX y ES. Un resultado sintético no acredita acceso comercial, disponibilidad ni cuota.
4. Conectar las comprobaciones a la plataforma de monitoreo y a un canal de guardia autorizado. Validar entrega, deduplicación y recuperación de alertas, además de comprobar que el monitor avise si el servicio no inicia. Las pruebas locales no enviaron alertas ni correo a personas.
