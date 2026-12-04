#!/usr/bin/env bash
# Runs on every Codespace start: brings up the whole demo in the background, so nobody has to run anything.
# Progress: logs/autostart.log. The dashboard is on port 8501 a few minutes after the Codespace starts.
cd "$(dirname "$0")/.."
if [ ! -f .env ] || [ ! -f keys/rsa_key.p8 ]; then
  echo "autostart skipped: .env or keys/rsa_key.p8 is missing"
  exit 0
fi
mkdir -p logs
setsid nohup bash -c '
  for i in $(seq 90); do docker info >/dev/null 2>&1 && break; sleep 2; done   # wait for the Docker daemon
  bash demo/start_demo.sh
' > logs/autostart.log 2>&1 < /dev/null &
echo "demo is starting in the background (logs/autostart.log)"
