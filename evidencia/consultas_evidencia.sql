\pset pager off
\echo '=== ULTIMAS EJECUCIONES ==='
SELECT job_name, status, duration_ms, read_count, write_count, skip_count
FROM batch_run_audit
ORDER BY job_execution_id DESC
LIMIT 12;

\echo '=== RESULTADO TRANSACCIONES ==='
SELECT COUNT(*) AS transacciones_validas,
       COUNT(*) FILTER (WHERE anomaly) AS anomalias,
       COUNT(DISTINCT transaction_id) AS ids_unicos
FROM processed_transactions;

\echo '=== RESULTADO INTERESES ==='
SELECT COUNT(*) AS cuentas_con_interes,
       COALESCE(SUM(interest_amount), 0)::numeric(18,2) AS interes_total
FROM account_interest_results;

\echo '=== RESULTADO ANUAL ==='
SELECT COUNT(*) AS movimientos_anuales,
       COUNT(DISTINCT account_id) AS cuentas,
       COALESCE(SUM(CASE WHEN movement_type = 'deposito' THEN amount ELSE -amount END), 0)::numeric(18,2) AS saldo_neto
FROM annual_movements;

\echo '=== REGISTROS RECHAZADOS ==='
SELECT run_id, job_name, COUNT(*) AS rechazados
FROM rejected_records
WHERE run_id = (SELECT MAX(run_id) FROM rejected_records)
GROUP BY run_id, job_name
ORDER BY job_name;

\echo '=== REPOSITORIO SPRING BATCH ==='
SELECT job_execution_id, job_instance_id, status, exit_code
FROM batch_job_execution
ORDER BY job_execution_id DESC
LIMIT 12;
