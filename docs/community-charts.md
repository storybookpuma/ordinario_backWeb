# Rankings de SongBox

## Datos y atribución

La clasificación utiliza la identidad interna del catálogo y los votos que la comunidad registró en SongBox. «Más reseñados» cuenta comentarios raíz de las fichas musicales. Las respuestas y los textos de las reseñas no forman parte del cálculo. Una entrada necesita al menos un voto en el periodo. No se consulta el historial de escucha ni se usa la popularidad, el género, la fecha de estreno, el audio o las métricas de Spotify para ordenar.

El servidor resuelve los alias del proveedor y los datos de presentación después de elegir los ganadores. El país solo se usa al resolver la información visible de la ficha. En la app, tocar el título abre SongBox y la marca enlaza al contenido de Spotify. Hay que conservar la atribución y revisar las condiciones aplicables al acceso de SongBox antes de publicar.

- [Política de Spotify, secciones II.4 y III.13](https://developer.spotify.com/policy)
- [Guía de diseño y atribución](https://developer.spotify.com/documentation/design)

## Cálculo

- Mejor valorados usa `(suma de votos + 5 × media de la categoría) / (cantidad de votos + 5)`. La media se calcula sobre los votos del periodo y tipo, antes de los filtros editoriales o de cantidad. Cinco es una decisión inicial de SongBox. La puntuación visible siempre representa el promedio aritmético.
- Mayor promedio ordena por la nota aritmética. Más votados ordena por el número de personas que calificaron. Más reseñados requiere al menos una reseña raíz del periodo.
- Los desempates usan la cantidad de votos, la media y el identificador interno. El límite se aplica después de los filtros. Modificar un voto conserva su fecha original.
- La vista previa de Inicio muestra hasta cinco canciones por promedio. La pestaña abre de forma predeterminada con el ajuste por número de votos.

## Activación en un entorno de prueba

1. Verificar el respaldo y la secuencia de migraciones. Aplicar `202612120003_community_charts.sql` después de las dos migraciones de la fase 3. Medir cuánto demora crear los índices en una copia de tamaño representativo antes de llevarlos al entorno público.
2. Desplegar el backend compatible. Comprobar con una sesión de prueba que `GET /charts/top_rated?entityType=album&limit=50&sort=weighted&days=30&minVotes=5` devuelve `ranking.filters`, `ranking.genres`, `ranking.decades` e `items`. Las peticiones antiguas sin filtros conservan su contrato.
3. Las etiquetas editoriales son opcionales. Registrar solo datos propios verificados en `public.songbox_editorial_tags`, mediante el rol de mantenimiento de la base y el UUID interno de `catalog_items`. Se admite un género principal y un año de publicación por obra. Para artistas se debe omitir el año. No usar un identificador externo como UUID ni poblar la tabla mediante el catálogo de Spotify. No hay etiquetas de ejemplo en la migración.
4. Confirmar que las opciones se ofrecen únicamente para las categorías y periodos con votos y etiquetas. El caché de la API dura hasta dos minutos. Cambiar de país no debe cambiar las posiciones.
5. Si todavía se usa el backend anterior, el cliente conserva los filtros locales de nota, votos y mínimo sobre los resultados recibidos. Al alcanzar 50 entradas se indica ese límite. No se ofrecen fechas, reseñas ni etiquetas sin soporte del servidor.

## Validación local

Desde el backend, `python -m scripts.rehearse_restore` ensaya la migración y los contratos sobre datos sintéticos antes y después de restaurar. Con PostgREST y Redis en PATH, `python -m scripts.loadtest.checks` verifica por HTTP que pueda aparecer un título fuera de los primeros 50 sin filtrar y que sus votos y portada se mantengan al cambiar de país.
