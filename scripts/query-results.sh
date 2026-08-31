#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ "${SKIP_DOCKER:-false}" == "true" ]]; then
  PSQL=(psql "${DB_URL:-postgresql://batch_user:batch_password@localhost:5432/bank_batch}")
else
  PSQL=(docker compose exec -T postgres psql -U batch_user -d bank_batch)
fi

"${PSQL[@]}" <<'SQL'
\pset pager off
SELECT job_name, status, duration_ms, read_count, write_count, skip_count
FROM batch_run_audit ORDER BY job_execution_id DESC LIMIT 12;

SELECT COUNT(*) AS transacciones_validas,
       COUNT(*) FILTER (WHERE anomaly) AS anomalias
FROM processed_transactions;

SELECT COUNT(*) AS cuentas_con_interes,
       SUM(interest_amount)::numeric(18,2) AS interes_total
FROM account_interest_results;

SELECT COUNT(*) AS movimientos_anuales,
       COUNT(DISTINCT account_id) AS cuentas
FROM annual_movements;

SELECT job_name, COUNT(*) AS rechazados
FROM rejected_records GROUP BY job_name ORDER BY job_name;
SQL
