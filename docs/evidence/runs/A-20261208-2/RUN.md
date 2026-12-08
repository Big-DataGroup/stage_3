# Ejecucion A-20261208-2

- Fecha de archivo (UTC): 2026-12-08 12:32:10
- Diseno: A
- Commit: `95c4d2ff6f7dcb22944fe5be8aff87bf68b54497` (con cambios sin commitear)
- Hosts fisicos en los logs: niamarttel (1)
- Maquina que archiva: niamarttel · Python 3.14.2
- Matriz nodo-por-tarea completa (todos los workers con las 3 tareas): NO (revisar node-task-matrix.md)
- Nota: Fallo inducido: kill forzado del worker 8082 durante la ingesta (lease 8 s, mirror 2000 ms). 2 tareas retomadas por 8081, 300/300 publicados, 8082 recuperado.

## Ficheros

| Fichero | Bytes | SHA-256 |
|---|---|---|
| `node-task-matrix.csv` | 314 | `6f9be4d4f31f792e...` |
| `node-task-matrix.md` | 3947 | `fc93f13958ae6b1d...` |
| `raw-logs/niamarttel-8081.events.jsonl` | 336774 | `b81b89c14dbafd6b...` |
| `raw-logs/niamarttel-8082.events.jsonl` | 21052 | `04428b8a973ae294...` |
| `raw-logs/niamarttel-coordinator-7000.events.jsonl` | 512817 | `69af0afeabdac37d...` |
| `reconciliation/1796732681258-before.json` | 900 | `202a58a2ab0e144c...` |
| `reconciliation/1796732704706-during.json` | 303124 | `13130627462423c7...` |
| `reconciliation/1796732983487-after.json` | 879452 | `848712d4adaa8542...` |
| `reconciliation/1796732999414-recuperado.json` | 879457 | `f33617a4a75c9237...` |
| `reconciliation/1796733078219-recuperado.json` | 905694 | `0680f3aac6fabca6...` |
| `reconciliation/faults.csv` | 175 | `afb778a64b0c6b90...` |
| `reconciliation/matriz-fallo.csv` | 357 | `9e231f6c6773a53f...` |
| `reconciliation/matriz-fallo.md` | 6004 | `35d70b73938dfe66...` |
| `reconciliation/reconciliation-fallo-takeovers.csv` | 428 | `cae0c2cb0597f8e9...` |
| `reconciliation/reconciliation-fallo.md` | 2698 | `ec3eea418e42a319...` |

## Como se genero

```
python scripts/collect_run.py --run-id A-20261208-2 --design A --note "Fallo inducido: kill forzado del worker 8082 durante la ingesta (lease 8 s, mirror 2000 ms). 2 tareas retomadas por 8081, 300/300 publicados, 8082 recuperado."
```

