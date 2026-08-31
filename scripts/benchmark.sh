#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVIDENCE_DIR="$ROOT_DIR/evidencia"
mkdir -p "$EVIDENCE_DIR"
cd "$ROOT_DIR"

if [[ "${SKIP_DOCKER:-false}" != "true" ]]; then
  docker compose up -d --wait postgres
fi
./mvnw -q -DskipTests package

RESULT="$EVIDENCE_DIR/benchmark_results.csv"
echo "grid_size,job,status,duration_ms,read_count,write_count,skip_count" > "$RESULT"

for size in 1 2 4 8; do
  LOG_FILE="$EVIDENCE_DIR/benchmark_grid_${size}.log"
  BATCH_GRID_SIZE="$size" BATCH_CORE_POOL_SIZE="$size" BATCH_MAX_POOL_SIZE="$size" \
    BATCH_INJECT_TRANSIENT_FAILURE=false \
    java -jar target/bank-batch-resilience-0.0.1-SNAPSHOT.jar --batch.job=all \
    | tee "$LOG_FILE"
  awk -F'\\|' -v grid="$size" '/EXECUTION_SUMMARY/ {
      prefix=$1; sub(/^.*EXECUTION_SUMMARY/, "", prefix);
      print grid "," $2 "," $3 "," $4 "," $5 "," $6 "," $7
    }' "$LOG_FILE" >> "$RESULT"
done

echo "Benchmark creado en $RESULT"
