# Persona 3: estado y análisis de evidencia disponible

Este análisis es retrospectivo: deriva métricas de los logs ya archivados en
[`../runs/INDEX.md`](../runs/INDEX.md). No es un benchmark controlado ni sustituye las
ejecuciones pareadas en máquinas físicas. Los CSV y JSON reproducibles están junto a este
archivo; se regeneran con `python scripts/experiments/analyze_archived_runs.py`.

## Resultados que sí se pueden afirmar

| Run ID | Trabajo completado | Búsqueda registrada | Frescura réplica (p95 / máx.) | Fallo y takeover |
|---|---|---|---|---|
| [A-20261208-1](../runs/A-20261208-1/RUN.md) | 300 ingestas: 4,79 tareas/s; 300 indexaciones: 4,90 tareas/s | 12 solicitudes, 12 HTTP 200; p95 interno 6,26 ms | 505 / 529 ms | Sin fallo inducido |
| [A-20261208-2](../runs/A-20261208-2/RUN.md) | 300 ingestas: 1,04 tareas/s; 300 indexaciones: 1,05 tareas/s | 10 solicitudes, 10 HTTP 200; p95 interno 6,87 ms | 491 / 82.778 ms | `kill` de proceso 8082; dos tareas retomadas en 17 y 52 ms |

Las tasas de trabajo se calculan entre el primer `task_claimed` y el último
`task_completed` de cada tipo. La latencia de búsqueda es `duration_us` del evento en el
worker y excluye cliente, red y gateway. La frescura procede de
`index_loaded.since_publish_ms`; el máximo de 82,78 s en A-20261208-2 es un outlier que no
debe ocultarse. Ninguno de estos datos equivale a p95 de latencia de cliente bajo carga
controlada.

Ambas ejecuciones del 8 de diciembre registran un solo host físico con dos procesos worker.
El fallo archivado es la terminación de un proceso en ese host, no la pérdida de una máquina.
Diez solicitudes de búsqueda en el ensayo de fallo no prueban disponibilidad continua ni
permiten medir con precisión una ventana sin servicio.

## Qué falta para cerrar Persona 3

- **Integración funcional A/B:** la implementación antigua de Diseño B no está conectada al
  runtime actual; no se ha verificado equivalencia sobre un corpus compartido.
- **Benchmark pareado:** ejecutar el mismo corpus, tokenizador, queries, calentamiento,
  ventana, recursos y repeticiones en ambos diseños; conservar p50/p95/máxima y errores del
  cliente.
- **Escalado físico:** medir baseline y al menos tres configuraciones de nodos, y por separado
  baseline y tres configuraciones de procesos, sobre hosts del laboratorio.
- **Ingesta/indexación y frescura:** registrar resultados completados, no solo el `202` de
  aceptación. Para la frescura de A, la herramienta puede exigir que el ID aparezca en una
  versión del índice posterior a la versión base.
- **Chaos/disponibilidad:** medir en carga continua las caídas de un nodo en ambos diseños y
  las caídas concurrentes exigidas; correlacionar respuestas fallidas, stale, timeouts,
  readiness, recuperación y takeover. Restaurar baseline entre escenarios.
- **Recursos por host:** ejecutar el recolector en cada máquina física para CPU, RAM y red;
  no hay CSV de `psutil` asociado a los runs archivados.
- **Trazabilidad final:** archivar logs y resultados con `scripts/collect_run.py`; mantener
  `docs/evidence/runs/INDEX.md` vinculado a tablas/gráficas de la memoria.

## Estado general del repositorio relacionado con esta entrega

El checkout actual tiene un flujo A con coordinator, workers, réplica local de índice y
búsqueda `GET /api/search`. Hay evidencia histórica útil de ingesta, indexación,
replicación y takeover. Diseño B conserva una implementación independiente y antigua:
el `WorkerNode` actual rechaza `SE_DESIGN=B`, y no hay evidencia de que ese diseño opere
con el flujo de ingesta/indexación actual. Por tanto, las herramientas y el análisis local
están listos, pero la comparación arquitectónica final depende de integrar/desplegar B y
ejecutar las pruebas físicas pendientes.

## Validación local realizada

El build Maven del checkout terminó correctamente y pasaron los 41 tests Java disponibles;
los 15 tests Python de las herramientas de experimentación también pasaron. Esto comprueba
compilación y lógica de las herramientas, pero no es una ejecución de benchmark ni valida
el comportamiento de ambos diseños en un clúster.
