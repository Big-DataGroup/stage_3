# Matriz nodo-por-tarea

| Host fisico | Worker | Procesos (pids) | Hilos con trabajo | Ingesta | Indexacion | Busqueda |
|---|---|---|---|---|---|---|
| niamarttel | niamarttel-8081 | 1 | 4 | OK x1 · `ingest-43-1` | OK x8 · `index-11-1` | OK x1 · `7ba5bc82-0c4b-4425-9743-61e9f27d0e76` |
| niamarttel | niamarttel-8082 | 1 | 5 | OK x9 · `ingest-19-1` | OK x4 · `index-11-2` | OK x1 · `56eeedea-a660-4106-961b-e3e9b400f6e5` |

## Resumen

- Workers con evidencia: **2**; hosts fisicos distintos: **1**.
- **AVISO:** hay un solo host fisico. Con un solo ordenador esto solo demuestra escalado de procesos, no despliegue en maquinas distintas.
- Todos los workers tienen ingesta, indexacion y busqueda ejecutadas con exito.

## Ejemplos enlazables (primera ejecucion de cada celda)

| Worker | Tarea | ID | Detalle | Hora (UTC) |
|---|---|---|---|---|
| niamarttel-8081 | INGEST | `ingest-43-1` | libro 43, hilo ingest-1, pid 28416 | 2026-12-05T17:12:51.647Z |
| niamarttel-8081 | INDEX | `index-11-1` | libro 11, hilo index-2, pid 28416 | 2026-12-05T17:12:51.668Z |
| niamarttel-8081 | SEARCH | `7ba5bc82-0c4b-4425-9743-61e9f27d0e76` | q=`mirror` version=1, hilo JettyServerThreadPool-24, pid 28416 | 2026-12-05T17:13:25.740Z |
| niamarttel-8082 | INGEST | `ingest-19-1` | libro 19, hilo ingest-1, pid 10916 | 2026-12-05T17:12:51.400Z |
| niamarttel-8082 | INDEX | `index-11-2` | libro 11, hilo index-1, pid 10916 | 2026-12-05T17:15:27.823Z |
| niamarttel-8082 | SEARCH | `56eeedea-a660-4106-961b-e3e9b400f6e5` | q=`mirror` version=1, hilo JettyServerThreadPool-23, pid 10916 | 2026-12-05T17:13:31.584Z |

## Trazabilidad de cada ejemplo

Para cada celda: la cadena de eventos del ID de ejemplo y los roles que tenia cada worker en el momento de la asignacion (prueba de por que le toco a ese nodo).

### niamarttel-8081 · INGEST · `ingest-43-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-05T17:12:51.552Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8081 |
| 2026-12-05T17:12:51.557Z | task_claimed | niamarttel-8081 | attempt=1 |
| 2026-12-05T17:12:51.644Z | document_stored | niamarttel-coordinator-7000 |  |
| 2026-12-05T17:12:51.647Z | task_completed | niamarttel-8081 | attempt=1, duration_ms=90 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH; `niamarttel-8082` = INGEST, INDEX, SEARCH

### niamarttel-8081 · INDEX · `index-11-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-05T17:12:51.501Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8081 |
| 2026-12-05T17:12:51.506Z | task_claimed | niamarttel-8081 | attempt=1 |
| 2026-12-05T17:12:51.666Z | segment_committed | niamarttel-coordinator-7000 |  |
| 2026-12-05T17:12:51.668Z | task_completed | niamarttel-8081 | attempt=1, duration_ms=162 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH; `niamarttel-8082` = INGEST, INDEX, SEARCH

### niamarttel-8081 · SEARCH · `7ba5bc82-0c4b-4425-9743-61e9f27d0e76`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-05T17:13:25.740Z | search_request | niamarttel-8081 | status=200, query=mirror, index_version=1, total=8, duration_us=8718 |

### niamarttel-8082 · INGEST · `ingest-19-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-05T17:12:51.326Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8082 |
| 2026-12-05T17:12:51.326Z | task_claimed | niamarttel-8082 | attempt=1 |
| 2026-12-05T17:12:51.399Z | document_stored | niamarttel-coordinator-7000 |  |
| 2026-12-05T17:12:51.400Z | task_completed | niamarttel-8082 | attempt=1, duration_ms=74 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH; `niamarttel-8082` = INGEST, INDEX, SEARCH

### niamarttel-8082 · INDEX · `index-11-2`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-05T17:15:27.770Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8082 |
| 2026-12-05T17:15:27.771Z | task_claimed | niamarttel-8082 | attempt=1 |
| 2026-12-05T17:15:27.822Z | segment_committed | niamarttel-coordinator-7000 |  |
| 2026-12-05T17:15:27.823Z | task_completed | niamarttel-8082 | attempt=1, duration_ms=52 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, SEARCH; `niamarttel-8082` = INGEST, INDEX, SEARCH

### niamarttel-8082 · SEARCH · `56eeedea-a660-4106-961b-e3e9b400f6e5`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-05T17:13:31.584Z | search_request | niamarttel-8082 | status=200, query=mirror, index_version=1, total=8, duration_us=6271 |

## Cambios de roles (sin recompilar)

| Hora (UTC) | Worker | Evento | Roles |
|---|---|---|---|
| 2026-12-05T17:12:30.779Z | niamarttel-8081 | worker_started | INGEST, INDEX, SEARCH |
| 2026-12-05T17:12:30.819Z | niamarttel-8081 | roles_applied | INGEST, INDEX, SEARCH |
| 2026-12-05T17:12:40.441Z | niamarttel-8082 | worker_started | INGEST, INDEX, SEARCH |
| 2026-12-05T17:12:40.471Z | niamarttel-8082 | roles_applied | INGEST, INDEX, SEARCH |
| 2026-12-05T17:15:22.667Z | niamarttel-8081 | roles_applied | INGEST, SEARCH |
| 2026-12-05T17:15:43.914Z | niamarttel-8081 | roles_applied | INGEST, INDEX, SEARCH |

## Infraestructura de soporte (no son workers de aplicacion)

- Coordinador `niamarttel-coordinator-7000` en niamarttel: 22 asignaciones de tareas registradas.

