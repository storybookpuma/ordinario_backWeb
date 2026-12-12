# SongBox y Spotify Business

Revisión del 11 de diciembre de 2026. Borrador para validar con el responsable de SongBox antes de enviarlo.

## Solicitud

Spotify exige una organización registrada con un producto público, verifica la empresa y revisa la integración. Entra en [Business](https://developer.spotify.com/business), elige **Apply here** y consulta el estado en Dashboard con la cuenta propietaria del Client ID. El [anuncio del 8 de diciembre](https://developer.spotify.com/blog/2026-12-08-updates-to-spotify-for-developers) retira el umbral de 250 000 usuarios mensuales. Las solicitudes de ampliación que seguían pendientes deben presentarse otra vez. Los cambios de condiciones para desarrolladores existentes entran en vigor el 7 de enero de 2027.

Prepara los datos legales y documentos de registro que pida la verificación de empresa. Como material de apoyo conviene tener un sitio público, un contacto corporativo, una demostración con datos ficticios, los enlaces HTTPS a privacidad, términos, soporte y baja, las estimaciones de tráfico por endpoint y ejemplos de atribución. No incluyas secretos, tokens ni historiales de personas reales.

### Descripción propuesta en inglés

SongBox is a non-streaming community for writing, reading and rating music reviews. Members sign in with a SongBox account. We request server-side catalog access using Client Credentials for search, album and track details, artist discographies and regional discovery. We request no user OAuth scopes. Members can open the matching release, song or artist in Spotify. Ratings, written reviews, favorites and community rankings come from SongBox interactions. New Plus sales are paused. We do not offer paid Spotify listening analytics or paid access to Spotify content.

Please confirm the permitted endpoints, market selection, editorial references, storage of identifiers for user-authored reviews and favorites, short-lived display caches and any additional requirements for public profiles. Please also confirm whether future paid customization of SongBox-authored themes and review drafts would be acceptable.

## Despliegue y datos anteriores

1. Rotar el secreto compartido anteriormente y actualizar solo el gestor de secretos del servidor. Confirmar el nivel del Client ID. Verificar responsable, soporte, dominio y textos jurídicos antes de usarlos.
2. Inventariar los datos heredados por origen. Revisar archivos temporales en Storage, cargas en cola, respaldos, sesiones y metadatos antiguos. Documentar las decisiones de conservación y purga sin borrar reseñas o votos. Detener y drenar los workers antiguos antes de habilitar la limpieza.
3. Aplicar en pruebas la migración 202612110006_spotify_privacy.sql después de las tablas de sincronización y perfiles de gustos. Verificar los permisos del rol de servicio. Ejecutar tests/spotify_privacy.sql solo en una base aislada con ON_ERROR_STOP. Después actualizar API, workers y app, en ese orden. Repetir la prueba desde una cuenta anterior y otra nueva. El script de migración instala la función y no elimina filas por sí solo.
4. POST /unlink_spotify elimina las credenciales almacenadas en SongBox, las señales de la API, el perfil sincronizado, los registros de sincronización y el perfil derivado del titular autenticado. DELETE /spotify/imports elimina las señales y los lotes importados manualmente y el perfil derivado. Las importaciones se gestionan por separado. Revisar además la revocación en la cuenta de Spotify. Si una solicitud comprende todos los datos personales, tramitar ambas operaciones y verificar también los archivos y copias restantes.
5. Comprobar los borrados anteriores a esta versión. La [política](https://developer.spotify.com/business/documentation/policy) fija un máximo de cinco días para dejar de tratar y eliminar los datos personales de Spotify al desconectar o expresar la intención de retirar el acceso. Los [términos](https://developer.spotify.com/terms) limitan las copias del catálogo y exigen informar y obtener aceptación. Revisar el mecanismo de aceptación para sesiones antiguas y conservar evidencia de la versión aceptada antes del lanzamiento.
6. Confirmar en las tiendas y en RevenueCat si hay productos ofertados en clientes antiguos, renovaciones o suscripciones activas. Decidir cómo atender a compradores anteriores antes de retirar beneficios. Validar restauración y gestión en sandbox. El cambio de interfaz no desactiva productos externos ni cancela renovaciones. No reactivar ventas basadas en el catálogo o estadísticas de escuchas.
