# Informe de reconciliacion

Fotos analizadas: 5

## Resumen por foto

| Foto | Hora (UTC) | Coord. | Workers | Version | Libros | Temporales | Problemas |
|---|---|---|---|---|---|---|---|
| before | 12:24:41 | OK | 2/2 | - | 0 | 0 | 0 |
| during | 12:25:04 | OK | 1/2 | 10 | 300 | 1 | 0 |
| after | 12:29:43 | OK | 1/2 | 144 | 300 | 1 | 0 |
| recuperado | 12:29:59 | OK | 1/2 | 144 | 300 | 1 | 0 |
| recuperado | 12:31:18 | OK | 2/2 | 144 | 300 | 0 | 0 |

## Detalle

### before
Sin hallazgos.

### during
- **UNAVAILABLE** · http://localhost:8082: no responde (<urlopen error [WinError 10061] No se puede establecer una conexión ya que el equipo de destino denegó expresamente dicha conexión>)

### after
- **UNAVAILABLE** · http://localhost:8082: no responde (<urlopen error [WinError 10061] No se puede establecer una conexión ya que el equipo de destino denegó expresamente dicha conexión>)

### recuperado
- **UNAVAILABLE** · http://localhost:8082: no responde (<urlopen error [WinError 10061] No se puede establecer una conexión ya que el equipo de destino denegó expresamente dicha conexión>)

### recuperado
Sin hallazgos.

## Estado del trabajo por foto

| Foto | Libros | PENDING_INGEST | INGESTING | STORED | INDEXING | INDEXED | PUBLISHED | FAILED |
|---|---|---|---|---|---|---|---|---|
| before | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| during | 300 | 262 | 4 | 0 | 0 | 0 | 34 | 0 |
| after | 300 | 0 | 0 | 0 | 0 | 0 | 300 | 0 |
| recuperado | 300 | 0 | 0 | 0 | 0 | 0 | 300 | 0 |
| recuperado | 300 | 0 | 0 | 0 | 0 | 0 | 300 | 0 |

## Tareas retomadas tras caducar su lease

- Leases caducados: **2** (retomados: **2**, aun sin retomar: **0**).
- Retomados por un worker distinto del que las perdio: **2**.
- Tiempo desde la caducidad hasta que otro worker la reclama: mediana 52 ms, maximo 52 ms.
- De las retomadas, completadas en la ultima foto: **2** de 2.

| Libro | Tipo | Tarea perdida | Perdida por | Tarea nueva | Retomada por | Retraso (ms) | Estado final |
|---|---|---|---|---|---|---|---|
| 1029 | INGEST | `ingest-1029-1` | niamarttel-8082 | `ingest-1029-2` | niamarttel-8081 | 17 | PUBLISHED |
| 1031 | INGEST | `ingest-1031-1` | niamarttel-8082 | `ingest-1031-2` | niamarttel-8081 | 52 | PUBLISHED |

## Veredicto

- Perdida de datos: **no observada**
- Divergencia de indice o checksums: **no observada**
- Trabajo duplicado: **no observado**
- Libros publicados en la ultima foto: **300** de 300
- Indisponibilidad temporal ya resuelta en la ultima foto: unavailable de http://localhost:8082

Nota: 'no observada' solo cubre lo medido en estas fotos; no demuestra ausencia de perdida en general.
