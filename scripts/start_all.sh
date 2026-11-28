#!/usr/bin/env bash
# Starts the streaming layer and Airflow.
set -euo pipefail
cd "$(dirname "$0")/.."
bash .devcontainer/write_config.sh
bash scripts/streaming.sh start
(cd airflow && astro dev start --no-browser --wait 10m)
echo "Airflow UI: port 8080"
