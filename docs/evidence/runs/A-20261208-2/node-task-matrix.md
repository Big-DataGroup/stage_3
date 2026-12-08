# Matriz nodo-por-tarea

| Host fisico | Worker | Procesos (pids) | Hilos con trabajo | Ingesta | Indexacion | Busqueda |
|---|---|---|---|---|---|---|
| niamarttel | niamarttel-8081 | 1 | 6 | OK x286 · `ingest-1000-1` | OK x287 · `index-1008-1` | OK x5 · `cd4eaa34-b09d-490a-8da0-0498f6743d0f` |
| niamarttel | niamarttel-8082 | 1 | 3 | **FALTA** | **FALTA** | OK x5 · `2ca97354-98ef-4ffb-abd1-85ce39873c76` |

## Resumen

- Workers con evidencia: **2**; hosts fisicos distintos: **1**.
- **AVISO:** hay un solo host fisico. Con un solo ordenador esto solo demuestra escalado de procesos, no despliegue en maquinas distintas.
- **Celdas sin evidencia:** niamarttel-8082 (niamarttel) sin INGEST, niamarttel-8082 (niamarttel) sin INDEX

## Ejemplos enlazables (primera ejecucion de cada celda)

| Worker | Tarea | ID | Detalle | Hora (UTC) |
|---|---|---|---|---|
| niamarttel-8081 | INGEST | `ingest-1000-1` | libro 1000, hilo ingest-2, pid 15192 | 2026-12-08T12:24:44.589Z |
| niamarttel-8081 | INDEX | `index-1008-1` | libro 1008, hilo index-2, pid 15192 | 2026-12-08T12:24:48.674Z |
| niamarttel-8081 | SEARCH | `cd4eaa34-b09d-490a-8da0-0498f6743d0f` | q=`mirror` version=144, hilo JettyServerThreadPool-18, pid 15192 | 2026-12-08T12:32:01.288Z |
| niamarttel-8082 | SEARCH | `2ca97354-98ef-4ffb-abd1-85ce39873c76` | q=`mirror` version=144, hilo JettyServerThreadPool-20, pid 25116 | 2026-12-08T12:32:01.327Z |

## Trazabilidad de cada ejemplo

Para cada celda: la cadena de eventos del ID de ejemplo y los roles que tenia cada worker en el momento de la asignacion (prueba de por que le toco a ese nodo).

### niamarttel-8081 · INGEST · `ingest-1000-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:24:42.507Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8081 |
| 2026-12-08T12:24:42.521Z | task_claimed | niamarttel-8081 | attempt=1 |
| 2026-12-08T12:24:44.588Z | document_stored | niamarttel-coordinator-7000 |  |
| 2026-12-08T12:24:44.589Z | task_completed | niamarttel-8081 | attempt=1, duration_ms=2068 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH

### niamarttel-8081 · INDEX · `index-1008-1`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:24:48.648Z | task_claimed | niamarttel-8081 | attempt=1 |
| 2026-12-08T12:24:48.648Z | task_assigned | niamarttel-coordinator-7000 | assigned_to=niamarttel-8081 |
| 2026-12-08T12:24:48.673Z | segment_committed | niamarttel-coordinator-7000 |  |
| 2026-12-08T12:24:48.674Z | task_completed | niamarttel-8081 | attempt=1, duration_ms=26 |

Roles activos en el instante de la asignacion: `niamarttel-8081` = INGEST, INDEX, SEARCH

### niamarttel-8081 · SEARCH · `cd4eaa34-b09d-490a-8da0-0498f6743d0f`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:32:01.288Z | search_request | niamarttel-8081 | status=200, query=mirror, index_version=144, total=58, duration_us=6869 |

### niamarttel-8082 · SEARCH · `2ca97354-98ef-4ffb-abd1-85ce39873c76`

| Hora (UTC) | Evento | Quien | Detalle |
|---|---|---|---|
| 2026-12-08T12:32:01.327Z | search_request | niamarttel-8082 | status=200, query=mirror, index_version=144, total=58, duration_us=4955 |

## Cambios de roles (sin recompilar)

| Hora (UTC) | Worker | Evento | Roles |
|---|---|---|---|
| 2026-12-08T12:24:20.047Z | niamarttel-8081 | worker_started | INGEST, INDEX, SEARCH |
| 2026-12-08T12:24:20.086Z | niamarttel-8081 | roles_applied | INGEST, INDEX, SEARCH |
| 2026-12-08T12:30:54.517Z | niamarttel-8082 | worker_started | INGEST, INDEX, SEARCH |
| 2026-12-08T12:30:54.547Z | niamarttel-8082 | roles_applied | INGEST, INDEX, SEARCH |

## Infraestructura de soporte (no son workers de aplicacion)

- Coordinador `niamarttel-coordinator-7000` en niamarttel: 602 asignaciones de tareas registradas.

