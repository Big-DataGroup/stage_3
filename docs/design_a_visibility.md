# Diseño A: regla de visibilidad de las actualizaciones del índice

Resumen: en el Diseño A cada nodo de búsqueda guarda una **copia completa** del índice en memoria. Un documento nuevo
es buscable en un nodo solo cuando ese nodo ha cargado y verificado la versión publicada que lo contiene.

## Regla (formulación corta)

1. Un documento pasa a estar en el índice cuando su segmento se confirma en el coordinador (`segment_committed`).
2. El coordinador agrupa los segmentos confirmados y publica una **versión completa e inmutable** (`index_published`,
   número de versión creciente, snapshot `.json.gz` + manifiesto con `sha256`). Cada `publish-ms` (por defecto 1000 ms)
   publica solo si hay segmentos nuevos.
3. Cada réplica consulta al coordinador cada `sync-ms` (por defecto 500 ms), descarga la versión nueva, **verifica el
   checksum**, construye la copia en memoria y entonces cambia una referencia atómica (`current = loaded`).
4. **Punto de visibilidad en una réplica = ese cambio de referencia** (evento `index_loaded`). Una consulta ve
   exactamente una versión completa, nunca una mezcla. La versión usada se devuelve en la cabecera `X-Index-Version`.
5. Entre la publicación y la carga, cada réplica puede servir la versión anterior (consulta **STALE**, temporal).
   Si el coordinador cae, las réplicas siguen sirviendo su última copia verificada.

## Readiness (contrato con Nginx)

`GET /internal/health/ready` devuelve **200 solo si** el proceso está en marcha, hay una versión verificada cargada y la
réplica ha sincronizado con el coordinador (o lo ha encontrado caído con copia local). En otro caso devuelve **503**.
Un nodo recién arrancado o reiniciado no recibe tráfico hasta cargar una versión.

## Cobertura de evidencia (generada automáticamente)

| Afirmación | Evidencia |
|---|---|
| Versión nueva se propaga a todas las réplicas | `docs/evidence/runs/A-20261208-1/reconciliation/reconciliation-sano.md` (foto `during`: 8082 en v58 con v59 publicada; foto `after`: ambas en v59) |
| Tiempo entre publicación y visibilidad | campo `since_publish_ms` del evento `index_loaded` en `raw-logs/*.events.jsonl` |
| Nodo caído no sirve y se recupera | `docs/evidence/runs/A-20261208-2/` (8082 `UNAVAILABLE`, luego 2/2 en versión 144) |
| Ninguna pérdida ni divergencia | veredicto de los informes de ambas ejecuciones |

## Qué NO garantiza

- No hay lectura-tras-escritura global: dos réplicas pueden servir versiones distintas durante unos cientos de ms.
- El coordinador es un punto único de fallo para **publicar** nuevas versiones (no para servir las ya cargadas).