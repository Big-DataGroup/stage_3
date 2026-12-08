# Ejecuciones archivadas

| Run ID | Fecha (UTC) | Diseno | Commit | Hosts | Matriz completa | Nota |
|---|---|---|---|---|---|---|
| [A-20261205-1](A-20261205-1/RUN.md) | 2026-12-05 17:22:10 | A | `b5f1370d` | 1 | si | Cambio de rol en caliente: 8081 pierde INDEX y 8082 indexa |
| [A-20261208-1](A-20261208-1/RUN.md) | 2026-12-08 12:19:18 | A | `23b509c1` | 1 | si | Linea base sana: 300 libros, 2 workers, sin fallos, mirror con delay 800 ms |
| [A-20261208-2](A-20261208-2/RUN.md) | 2026-12-08 12:32:10 | A | `95c4d2ff` | 1 | no | Fallo inducido: kill forzado del worker 8082 durante la ingesta (lease 8 s, mirror 2000 ms). 2 tareas retomadas por 8081, 300/300 publicados, 8082 recuperado. |
