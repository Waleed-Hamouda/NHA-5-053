#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

curl -sSL install.astronomer.io | sudo bash -s
astro telemetry disable >/dev/null 2>&1 || true

python3 -m venv .venv
.venv/bin/pip install --quiet --upgrade pip
.venv/bin/pip install --quiet -r streaming/requirements.txt

bash .devcontainer/write_config.sh
