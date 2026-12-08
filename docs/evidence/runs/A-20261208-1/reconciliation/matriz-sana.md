# Matriz nodo-por-tarea

| Host fisico | Worker | Procesos (pids) | Hilos con trabajo | Ingesta | Indexacion | Busqueda |
|---|---|---|---|---|---|---|
| niamarttel | niamarttel-8081 | 1 | 7 | OK x150 · `ingest-1001-1` | OK x145 · `index-1000-1` | OK x6 · `bc856ef7-5cb0-4da4-888a-eca2992020b1` |
| niamarttel | niamarttel-8082 | 1 | 7 | OK x150 · `ingest-1003-1` | OK x155 · `index-1002-1` | OK x6 · `2fbec08f-0de2-4184-a0e3-af84342ae9a7` |

## Resumen

- Workers con evidencia: **2**; hosts fisicos distintos: **1**.
- **AVISO:** hay un solo host fisico. Con un solo ordenador esto solo demuestra escalado de procesos, no despliegue en maquinas distintas.
- Todos los workers tienen ingesta, indexacion y busqueda ejecutadas con exito.

## Ejemplos enlazables (primera ejecucion de cada celda)

| Worker | Tarea | ID | Detalle | Hora (UTC) |
|---|---|---|---|---|
| niamarttel-8081 | INGEST | `ingest-1001-1` | libro 1001, hilo ingest-2, pid 6152 | 2026-12-08T12:12:53.038Z |
| niamarttel-8081 | INDEX | `index-1000-1` | libro 1000, hilo index-1, pid 6152 | 2026-12-08T12:12:53.754Z |
| niamarttel-8081 | SEARCH | `bc856ef7-5cb0-4da4-888a-eca2992020b1` | q=`mirror` version=59, hilo JettyServerThreadPool-18, pid 6152 | 2026-12-08T12:17:21.206Z |
| niamarttel-8082 | INGEST | `ingest-1003-1` | libro 1003, hilo ingest-2, pid 18532 | 2026-12-08T12:12:53.043Z |
| niamarttel-8082 | INDEX | `index-1002-1` | libro 1002, hilo index-2, pid 18532 | 2026-12-08T12:12:53.787Z |
| niamarttel-8082 | SEARCH | `2fbec08f-0de2-4184-a0e3-af84342ae9a7` | q=`mirror` version=59, hilo JettyServerThreadPool-20, pid 18532 | 2026-12-08T12:17:21.328Z |

## Trazabilidad de cada ejemplo

Para cada celda: la cadena de eventos del ID de ejemplo y los roles que tenia cada worker en el momento de la asignacion (prueba de por que le toco a ese nodo).

### niamarttel-8081 · INGEST · `ingest-1001-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:12:51.984Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8081 |
| 2026-12-08T12:12:52.020Z | task_claimed | niamarttel-8081 | attempt=1 |
| 2026-12-08T12:12:53.037Z | document_stored | niamarttel-coordinator-7000 |  |
| 2026-12-08T12:12:53.038Z | task_completed | niamarttel-8081 | attempt=1, duration_ms=1018 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH; `niamarttel-8082` = INGEST, INDEX, SEARCH

### niamarttel-8081 · INDEX · `index-1000-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:12:53.479Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8081 |
| 2026-12-08T12:12:53.480Z | task_claimed | niamarttel-8081 | attempt=1 |
| 2026-12-08T12:12:53.751Z | segment_committed | niamarttel-coordinator-7000 |  |
| 2026-12-08T12:12:53.754Z | task_completed | niamarttel-8081 | attempt=1, duration_ms=274 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH; `niamarttel-8082` = INGEST, INDEX, SEARCH

### niamarttel-8081 · SEARCH · `bc856ef7-5cb0-4da4-888a-eca2992020b1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:17:21.206Z | search_request | niamarttel-8081 | status=200, query=mirror, index_version=59, total=58, duration_us=6168 |

### niamarttel-8082 · INGEST · `ingest-1003-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:12:52.025Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8082 |
| 2026-12-08T12:12:52.031Z | task_claimed | niamarttel-8082 | attempt=1 |
| 2026-12-08T12:12:53.043Z | task_completed | niamarttel-8082 | attempt=1, duration_ms=1012 |
| 2026-12-08T12:12:53.043Z | document_stored | niamarttel-coordinator-7000 |  |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH; `niamarttel-8082` = INGEST, INDEX, SEARCH

### niamarttel-8082 · INDEX · `index-1002-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:12:53.488Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8082 |
| 2026-12-08T12:12:53.489Z | task_claimed | niamarttel-8082 | attempt=1 |
| 2026-12-08T12:12:53.783Z | segment_committed | niamarttel-coordinator-7000 |  |
| 2026-12-08T12:12:53.787Z | task_completed | niamarttel-8082 | attempt=1, duration_ms=298 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH; `niamarttel-8082` = INGEST, INDEX, SEARCH

### niamarttel-8082 · SEARCH · `2fbec08f-0de2-4184-a0e3-af84342ae9a7`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:17:21.328Z | search_request | niamarttel-8082 | status=200, query=mirror, index_version=59, total=58, duration_us=6263 |

## Cambios de roles (sin recompilar)

| Hora (UTC) | Worker | Evento | Roles |
|---|---|---|---|
| 2026-12-08T12:11:47.782Z | niamarttel-8081 | worker_started | INGEST, INDEX, SEARCH |
| 2026-12-08T12:11:47.797Z | niamarttel-8081 | roles_applied | INGEST, INDEX, SEARCH |
| 2026-12-08T12:12:26.459Z | niamarttel-8082 | worker_started | INGEST, INDEX, SEARCH |
| 2026-12-08T12:12:26.506Z | niamarttel-8082 | roles_applied | INGEST, INDEX, SEARCH |

## Infraestructura de soporte (no son workers de aplicacion)

- Coordinador `niamarttel-coordinator-7000` en niamarttel: 600 asignaciones de tareas registradas.

