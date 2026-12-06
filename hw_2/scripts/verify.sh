#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Keep previous evidence intact if a run fails or the warehouse is not fresh.
report=$(mktemp evidence/.acceptance.XXXXXX)
trap 'rm -f "$report"' EXIT
docker compose exec -T airflow-scheduler \
  python /opt/airflow/project/scripts/smoke_test.py > "$report"
mv "$report" evidence/acceptance.json
echo 'Acceptance checks passed. Report: evidence/acceptance.json'
