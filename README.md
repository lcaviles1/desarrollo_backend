# Optimización de procesos batch bancarios

Solución de la Experiencia 1, semana 3, para migrar procesos legacy del Banco XYZ a un flujo resiliente con Spring Batch. Procesa tres CSV, aplica validaciones y transformaciones de negocio, distribuye cada archivo en particiones concurrentes y persiste tanto los resultados como la metadata de ejecución en PostgreSQL.

## Qué resuelve

| Job | Entrada | Transformación y salida |
|---|---|---|
| `dailyTransactionJob` | `transacciones.csv` | Valida transacciones, identifica montos anómalos desde $2.500, guarda el detalle y construye el resumen diario. |
| `monthlyInterestJob` | `intereses.csv` | Valida cuentas, calcula interés mensual por tipo y actualiza el saldo de cada cuenta mediante upsert. |
| `annualStatementJob` | `cuentas_anuales.csv` | Normaliza movimientos, genera claves idempotentes y construye estados anuales por cuenta. |

Los datos pertenecen al repositorio docente [KariVillagran/bank_legacy_data](https://github.com/KariVillagran/bank_legacy_data), revisión `ef9c7bb1c5a820b1a24220d482d1a85149cb4cbe`.

## Arquitectura

```mermaid
flowchart LR
    CSV[CSV legacy] --> P[LineRangePartitioner]
    P --> W1[Worker 1]
    P --> W2[Worker 2]
    P --> WN[Worker N]
    W1 --> R[Reader por rango]
    W2 --> R
    WN --> R
    R --> V[Processor: validar y transformar]
    V -->|válido| DB[(PostgreSQL)]
    V -->|dato inválido| REJ[(rejected_records)]
    V -->|fallo transitorio| RETRY[Retry + backoff]
    DB --> SUM[Step de agregación]
    SUM --> AUD[(resúmenes + auditoría)]
```

Cada job sigue el flujo `prepareStep -> managerStep/workerStep particionado -> summaryStep` (el job de intereses no requiere un resumen adicional porque su writer ya materializa el resultado final). `TaskExecutorPartitionHandler` distribuye rangos de líneas y `ThreadPoolTaskExecutor` limita los workers activos. El `JobRepository` JDBC conserva instancias, ejecuciones y contextos para permitir reinicios reales.

## Requisitos

- Java 21.
- Docker Desktop con Docker Compose. No se requiere instalar Maven: se incluye Maven Wrapper.
- Puertos libres para PostgreSQL (`5432` por defecto).

## Ejecución rápida

Desde la raíz del proyecto:

```bash
./scripts/run-all.sh
```

El script levanta PostgreSQL, compila, ejecuta las pruebas y procesa los tres jobs. Para consultar los resultados:

```bash
./scripts/query-results.sh
```

Para detener la base cuando ya no se use:

```bash
docker compose down
```

## Ejecución individual

```bash
./scripts/run-job.sh daily-transactions
./scripts/run-job.sh monthly-interest
./scripts/run-job.sh annual-statements
```

Valores admitidos: `daily-transactions`, `monthly-interest`, `annual-statements` y `all`.

## Validaciones y transformaciones

| Flujo | Validaciones recuperables (`skip`) | Transformaciones |
|---|---|---|
| Transacciones | ID positivo, fecha válida, monto positivo y tipo `credito/debito`. | Normalización de tipo, fecha flexible y marca `MONTO_ALTO`. |
| Intereses | Cuenta positiva, titular informado, saldo positivo, edad 18–100 y tipo conocido. | Tasas: ahorro 0,50 %, préstamo 1,50 %, hipoteca 0,35 %; redondeo monetario HALF_UP. |
| Anual | Cuenta positiva, fecha válida, tipo `deposito/retiro/compra` y monto positivo. | Descripción faltante normalizada, clave SHA-256 idempotente y agregación por año/cuenta. |

Un registro inválido no detiene el lote: se guarda con fase, job, step, dato original y excepción en `rejected_records`. Una excepción técnica no catalogada como recuperable sí hace fallar el step.

## Escalado y comparación

El número de particiones y el pool son parámetros externos. La evidencia incluida se obtuvo con los mismos tres archivos y `chunk-size=50`:

| Workers | Transacciones | Intereses | Anual | Total |
|---:|---:|---:|---:|---:|
| 1 | 203 ms | 101 ms | 109 ms | 413 ms |
| 2 | 163 ms | 61 ms | 83 ms | 307 ms |
| 4 | 135 ms | 66 ms | 76 ms | **277 ms** |
| 8 | 145 ms | 75 ms | 65 ms | 285 ms |

La configuración recomendada para este volumen es 4 workers: reduce 32,9 % el tiempo total frente a la ejecución lineal y evita el sobrecosto observado con 8. En producción debe repetirse la medición con el volumen, CPU, disco y base reales.

Para regenerar la comparación:

```bash
./scripts/benchmark.sh
```

Los resultados quedan en `evidencia/benchmark_results.csv` y en un log por configuración.

## Resiliencia, repetición y reejecución

- `retry-limit=3` solo para excepciones transitorias de acceso a datos.
- Backoff exponencial: 100 ms inicial, multiplicador 2 y máximo 1.000 ms.
- `skip-limit=1000` para datos de negocio o líneas mal formadas. El límite permite comparar también el modo lineal con el dataset docente, que posee más de 500 filas inválidas en dos archivos; no se omiten errores técnicos.
- `SkipListener` crea trazabilidad de todo rechazo.
- Los writers usan upsert y claves deterministas. En transacciones e intereses prevalece la última línea del archivo, evitando que el orden concurrente altere el resultado cuando existen IDs repetidos.
- El writer mensual ordena cada chunk por cuenta, reduciendo ciclos de bloqueo entre particiones.
- La metadata JDBC de Spring Batch identifica cada instancia mediante `run.id` y `dataset`.

Para demostrar un reintento controlado, sin provocar un fallo permanente:

```bash
BATCH_INJECT_TRANSIENT_FAILURE=true ./scripts/run-all.sh
```

Para reanudar un job fallido se conserva el mismo `run.id`:

```bash
BATCH_RUN_ID=2026083002 ./scripts/run-job.sh monthly-interest
```

Spring Batch omite los steps ya completados y ejecuta solo los pendientes. Para una ejecución completa nueva, se usa otro `run.id` o se omite la variable para que se genere uno.

## Parámetros ajustables

| Variable | Predeterminado | Propósito |
|---|---:|---|
| `BATCH_GRID_SIZE` | 4 | Número de particiones. |
| `BATCH_CORE_POOL_SIZE` | 4 | Hilos base del pool. |
| `BATCH_MAX_POOL_SIZE` | 8 | Máximo de hilos. |
| `BATCH_CHUNK_SIZE` | 50 | Registros por transacción. |
| `BATCH_SKIP_LIMIT` | 1000 | Máximo de datos recuperables omitidos por step. |
| `BATCH_RETRY_LIMIT` | 3 | Intentos ante fallos transitorios. |
| `BATCH_RETRY_INITIAL_INTERVAL_MS` | 100 | Espera inicial del retry. |
| `BATCH_RETRY_MAX_INTERVAL_MS` | 1000 | Espera máxima. |
| `BATCH_RETRY_MULTIPLIER` | 2.0 | Crecimiento exponencial. |
| `DB_POOL_SIZE` | 12 | Conexiones máximas a PostgreSQL. |

## Persistencia

Además de las tablas estándar `BATCH_*`, se crean:

- `processed_transactions` y `daily_transaction_summary`.
- `account_interest_results`.
- `annual_movements` y `annual_account_summaries`.
- `rejected_records` y `batch_run_audit`.

El esquema está en `src/main/resources/schema.sql` y se inicializa automáticamente.

## Pruebas y evidencia

```bash
./mvnw clean test package
```

Las pruebas unitarias cubren validaciones, cálculos, normalización y reparto completo/no superpuesto de rangos. La carpeta `evidencia/` contiene:

- ejecución completa con retry controlado;
- reanudación del job que había fallado;
- logs y CSV de benchmark 1/2/4/8;
- consultas y resultados reales de PostgreSQL.
- compilación y 6 pruebas automatizadas aprobadas.

El detalle de diseño está en `PROPUESTA_TECNICA.md`.

