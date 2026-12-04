#!/usr/bin/env bash
# Starts the whole pipeline (Kafka, streaming services, Airflow) and the live demo dashboard on port 8501.
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/start_all.sh
(cd airflow && astro dev run dags unpause iot_elt_pipeline >/dev/null 2>&1) || echo "could not unpause the DAG; the dashboard does it on the first trigger"
pkill -f "demo/dashboard.py" 2>/dev/null || true
mkdir -p logs
nohup .venv/bin/python -u demo/dashboard.py > logs/dashboard.log 2>&1 &
sleep 3
curl -sf http://localhost:8501/api/state >/dev/null && echo "Demo dashboard: port 8501" || { tail -20 logs/dashboard.log; exit 1; }
