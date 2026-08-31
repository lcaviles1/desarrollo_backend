# Propuesta técnica: escalado y resiliencia del batch bancario

## 1. Contexto y objetivo

El sistema legacy del Banco XYZ procesa transacciones diarias, intereses mensuales y movimientos anuales desde archivos CSV. El objetivo es reducir los tiempos, aislar datos defectuosos, soportar fallos técnicos transitorios y poder reiniciar una ejecución sin repetir trabajo ya confirmado.

La solución implementa tres jobs independientes en Spring Batch y utiliza PostgreSQL tanto para los datos de negocio como para el `JobRepository` persistente.

## 2. Diseño de los jobs

### 2.1 Transacciones diarias

1. `transactionPrepareStep`: limpia solo las tablas materializadas de este flujo al iniciar una instancia nueva.
2. `transactionManagerStep`: divide 1.000 líneas de datos en N rangos.
3. `transactionWorkerStep`: lee su rango, valida, transforma y realiza upsert.
4. `transactionSummaryStep`: agrupa por fecha, créditos, débitos, anomalías y monto neto.

### 2.2 Intereses mensuales

1. `interestPrepareStep`: prepara la salida de una instancia nueva.
2. `interestManagerStep`: distribuye rangos.
3. `interestWorkerStep`: valida cuenta/titular/saldo/edad/tipo, calcula interés y actualiza la cuenta.

Los ítems de cada chunk se ordenan por `accountId` antes del upsert para adquirir bloqueos en un orden estable. Si un ID aparece varias veces, `source_line` garantiza que prevalezca la última aparición del CSV, con independencia del orden de término de los workers.

### 2.3 Estados anuales

1. `annualPrepareStep`: prepara detalle y resumen.
2. `annualManagerStep`: distribuye rangos.
3. `annualWorkerStep`: valida, normaliza y persiste movimientos con una clave SHA-256 determinista.
4. `annualSummaryStep`: calcula depósitos, retiros, compras y variación neta por cuenta/año.

## 3. Estrategia de escalado

Se escogió particionamiento local porque los archivos pueden dividirse por rangos de líneas sin coordinación externa. `LineRangePartitioner` calcula intervalos inclusivos, y cada reader salta hasta su inicio y limita la lectura hasta su fin. `TaskExecutorPartitionHandler` delega las particiones a un pool acotado.

Los parámetros `grid-size`, `core-pool-size`, `max-pool-size` y `chunk-size` son externos. Esto permite ajustar concurrencia y costo transaccional sin recompilar.

La prueba controlada, con los mismos datos y chunk 50, produjo:

| Workers | Total de los tres jobs | Variación frente a 1 |
|---:|---:|---:|
| 1 | 413 ms | base |
| 2 | 307 ms | -25,7 % |
| 4 | 277 ms | **-32,9 %** |
| 8 | 285 ms | -31,0 % |

Se recomienda 4: es el menor total medido. Ocho workers mejoraron el job anual, pero aumentaron coordinación y contención en los otros dos. Los tiempos son evidencia comparativa local, no un SLA.

## 4. Políticas de ejecución

### Finalización

- El job queda `COMPLETED` aunque existan datos de negocio inválidos dentro del límite; cada rechazo queda auditado.
- Un error técnico no recuperable, o superar el límite, deja el step y el job en `FAILED`.
- El proceso de línea de comandos devuelve error si cualquiera de los jobs falla.

### Repetición

- Solo se reintentan subtipos de `TransientDataAccessException`.
- Máximo predeterminado: 3 intentos.
- Backoff exponencial: 100, 200 y hasta 1.000 ms.
- No se reintenta una validación de negocio porque repetirla no cambia el dato.

### Omisión

- Se omiten `DataValidationException` y `FlatFileParseException`.
- Límite configurable por step: 1.000.
- `RejectedRecordSkipListener` conserva job, run, step, fase, fila, tipo y mensaje de error.

### Reejecución y reinicio

- `run.id + dataset` identifican una instancia.
- Mismo `run.id`: reinicio de una instancia fallida; se omiten steps completados.
- Nuevo `run.id`: ejecución completa nueva.
- Writers idempotentes y agregaciones reconstruibles evitan duplicación.
- El repositorio JDBC conserva estados y contextos incluso si se reinicia la JVM.

La evidencia `reinicio_job_fallido.log` muestra que `interestPrepareStep` fue reconocido como completado y solo se reanudó `interestWorkerStep:partition1` (100 filas pendientes).

## 5. Integridad y consistencia

- Restricciones SQL validan claves, montos, edades y catálogos.
- Upsert evita duplicados ante reejecución.
- `source_line` resuelve duplicados de entrada de manera determinista.
- La clave anual derivada del contenido hace idempotentes los movimientos idénticos.
- Cada chunk se confirma en una transacción; un rollback no deja una fracción del chunk confirmada.
- La agregación se ejecuta solo después de completar todas las particiones.

## 6. Observabilidad

- Logs con hilo, job, step, duración y estado.
- `batch_run_audit` resume leídos, escritos, omitidos y duración por ejecución.
- `rejected_records` permite analizar calidad del dato.
- Tablas `BATCH_*` permiten inspeccionar instancias, ejecuciones y reinicios.
- `EXECUTION_SUMMARY` entrega una línea estable para automatizar benchmarks.

## 7. Riesgos y evolución

- Para volúmenes que ya no quepan cómodamente en un host, el mismo diseño puede evolucionar a particionamiento remoto.
- Las tasas de interés deben externalizarse a una tabla versionada si pasan a ser reglas administrables.
- El límite de skip debe acompañarse con alertas por porcentaje de rechazo en producción.
- Las credenciales deben provenir de secretos del entorno y no del repositorio.
- Antes de producción deben ejecutarse benchmarks con volumen representativo y límites reales de conexiones.

## 8. Conclusión

La propuesta transforma los tres procesos legacy en jobs separados, paralelos, observables, idempotentes y reiniciables. La configuración seleccionada mejora el tiempo medido sin aumentar innecesariamente la concurrencia y diferencia correctamente datos defectuosos de fallos técnicos transitorios.

