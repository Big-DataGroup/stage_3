# Informe de reconciliacion

Fotos analizadas: 3

## Resumen por foto

| Foto | Hora (UTC) | Coord. | Workers | Version | Libros | Temporales | Problemas |
|---|---|---|---|---|---|---|---|
| before | 12:13:34 | OK | 2/2 | 39 | 300 | 0 | 0 |
| during | 12:13:54 | OK | 2/2 | 59 | 300 | 1 | 0 |
| after | 12:14:22 | OK | 2/2 | 59 | 300 | 0 | 0 |

## Detalle

### before
Sin hallazgos.

### during
- **STALE** · http://localhost:8082: sirve la version 58; la ultima publicada es 59

### after
Sin hallazgos.

## Estado del trabajo por foto

| Foto | Libros | PENDING_INGEST | INGESTING | STORED | INDEXING | INDEXED | PUBLISHED | FAILED |
|---|---|---|---|---|---|---|---|---|
| before | 300 | 96 | 4 | 0 | 2 | 0 | 198 | 0 |
| during | 300 | 0 | 0 | 0 | 0 | 0 | 300 | 0 |
| after | 300 | 0 | 0 | 0 | 0 | 0 | 300 | 0 |

## Tareas retomadas tras caducar su lease

Ningun lease caduco: no hubo tareas abandonadas por un worker.

## Veredicto

- Perdida de datos: **no observada**
- Divergencia de indice o checksums: **no observada**
- Trabajo duplicado: **no observado**
- Libros publicados en la ultima foto: **300** de 300
- Indisponibilidad temporal ya resuelta en la ultima foto: stale de http://localhost:8082

Nota: 'no observada' solo cubre lo medido en estas fotos; no demuestra ausencia de perdida en general.
