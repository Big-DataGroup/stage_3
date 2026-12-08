# Ejecucion A-20261208-1

- Fecha de archivo (UTC): 2026-12-08 12:19:18
- Diseno: A
- Commit: `23b509c1b92f16d7b19be34396ee1465ecdeff72` (con cambios sin commitear)
- Hosts fisicos en los logs: niamarttel (1)
- Maquina que archiva: niamarttel · Python 3.14.2
- Matriz nodo-por-tarea completa (todos los workers con las 3 tareas): si
- Nota: Linea base sana: 300 libros, 2 workers, sin fallos, mirror con delay 800 ms

## Ficheros

| Fichero | Bytes | SHA-256 |
|---|---|---|
| `node-task-matrix.csv` | 342 | `a742bf22fcdecdad...` |
| `node-task-matrix.md` | 5472 | `c5bcf35ad9ac0a3a...` |
| `raw-logs/niamarttel-8081.events.jsonl` | 168310 | `1d42fb3ca88bb2e0...` |
| `raw-logs/niamarttel-8082.events.jsonl` | 173810 | `ec6f9d74de5e81e7...` |
| `raw-logs/niamarttel-coordinator-7000.events.jsonl` | 553605 | `f1499034f6579b22...` |
| `reconciliation/1796732014373-before.json` | 678773 | `f550185c89761d51...` |
| `reconciliation/1796732034992-during.json` | 903953 | `b6f024c686aea10d...` |
| `reconciliation/1796732062817-after.json` | 904474 | `d2e3c5109dec46df...` |
| `reconciliation/matriz-sana.csv` | 342 | `a742bf22fcdecdad...` |
| `reconciliation/matriz-sana.md` | 5472 | `c5bcf35ad9ac0a3a...` |
| `reconciliation/reconciliation-sano.md` | 1360 | `011dd486ef04651a...` |

## Como se genero

```
python scripts/collect_run.py --run-id A-20261208-1 --design A --note "Linea base sana: 300 libros, 2 workers, sin fallos, mirror con delay 800 ms"
```

