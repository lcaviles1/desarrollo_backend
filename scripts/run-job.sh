#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Uso: $0 {daily-transactions|monthly-interest|annual-statements} [argumentos adicionales]" >&2
  exit 2
fi

JOB_NAME="$1"
shift
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker compose up -d --wait postgres
./mvnw -q -DskipTests package
java -jar target/bank-batch-resilience-0.0.1-SNAPSHOT.jar --batch.job="$JOB_NAME" "$@"
