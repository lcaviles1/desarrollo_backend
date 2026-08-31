# Evidencia de ejecución

Todas las evidencias fueron generadas ejecutando el proyecto contra PostgreSQL con Java 21.

## Ejecución completa y retry

`ejecucion_completa.log` registra una corrida con 4 workers y un fallo transitorio controlado por job. En los tres casos aparece `REINTENTO_TRANSITORIO intento=1` y luego estado `COMPLETED`:

| Job | Leídos | Escritos | Omitidos |
|---|---:|---:|---:|
| Transacciones diarias | 1.000 | 401 | 599 |
| Intereses mensuales | 1.000 | 370 | 630 |
| Estados anuales | 1.000 | 614 | 386 |

## Reinicio de una ejecución fallida

`reinicio_job_fallido.log` reutiliza `run.id=2026083002` después de un fallo técnico previo del job mensual. La salida demuestra:

- `interestPrepareStep`: “already complete”, no se vuelve a ejecutar.
- Se retoma únicamente `interestWorkerStep:partition1`.
- Se procesan las 100 filas pendientes: 27 escritas y 73 omitidas.
- La misma instancia termina `COMPLETED`.

## Benchmark

`benchmark_results.csv` y los cuatro `benchmark_grid_*.log` comparan 1, 2, 4 y 8 workers. Todos conservan exactamente los mismos conteos de lectura/escritura/omisión, confirmando consistencia funcional.

| Workers | Total medido |
|---:|---:|
| 1 | 413 ms |
| 2 | 307 ms |
| 4 | **277 ms** |
| 8 | 285 ms |

## Base de datos

`consultas_evidencia.sql` es reproducible y `resultados_base_datos.txt` contiene su salida. El último estado materializado incluye:

- 401 transacciones válidas, 63 anomalías y 401 IDs únicos.
- 50 cuentas únicas con resultado de interés; interés agregado $2.889,50.
- 614 movimientos anuales válidos para 20 cuentas.
- Rechazos de la última corrida: 599, 630 y 386, coincidentes con la auditoría de los jobs.

Los 370 writes mensuales son operaciones válidas procesadas; el resultado final tiene 50 cuentas porque el CSV docente repite IDs. La columna `source_line` hace prevalecer de forma determinista la última fila.

## Compilación y pruebas

`pruebas_automatizadas.txt` registra `BUILD SUCCESS` y 6 pruebas aprobadas, sin fallos ni errores. Se validan reglas de los tres processors y que el particionador cubra todas las líneas exactamente una vez.
