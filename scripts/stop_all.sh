#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
(cd airflow && astro dev stop) || true
bash scripts/streaming.sh stop
