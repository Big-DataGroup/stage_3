# Ejecucion A-20261205-1

- Fecha de archivo (UTC): 2026-12-05 17:22:10
- Diseno: A
- Commit: `b5f1370d84dd33262669e5bb05134966d32fbf25` (con cambios sin commitear)
- Hosts fisicos en los logs: niamarttel (1)
- Maquina que archiva: niamarttel · Python 3.14.2
- Matriz nodo-por-tarea completa (todos los workers con las 3 tareas): si
- Nota: Cambio de rol en caliente: 8081 pierde INDEX y 8082 indexa

## Ficheros

| Fichero | Bytes | SHA-256 |
|---|---|---|
| `node-task-matrix.csv` | 327 | `e378b6b70516eeea...` |
| `node-task-matrix.md` | 5585 | `1515fa7830c797f5...` |
| `raw-logs/coord.events.jsonl` | 18025 | `3d1f4150245d4f2a...` |
| `raw-logs/niamarttel-8081.events.jsonl` | 6328 | `c3d1383f4bbb5ae6...` |
| `raw-logs/niamarttel-8082.events.jsonl` | 7845 | `38bfb47a6b1a9102...` |

## Como se genero

```
python scripts/collect_run.py --run-id A-20261205-1 --design A --note "Cambio de rol en caliente: 8081 pierde INDEX y 8082 indexa"
```

