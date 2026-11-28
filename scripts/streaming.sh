#!/usr/bin/env bash
# Streaming layer: Kafka, ingestion API, Snowflake consumer, generator and anomaly detection.
# Usage: scripts/streaming.sh start|stop|status
set -euo pipefail
cd "$(dirname "$0")/.."

KAFKA_CONTAINER=kafka-iot
KAFKA_IMAGE=apache/kafka:3.7.0
KAFKA_PORT=19092
TOPIC=sensor-readings
API_URL=http://127.0.0.1:8001
PY=.venv/bin/python
export KAFKA_SERVERS="localhost:$KAFKA_PORT"
mkdir -p logs

stop_scripts() {
  pkill -f "streaming/[a-z_]+\.py" 2>/dev/null && echo "stopped python scripts" || echo "no python scripts running"
}

start_kafka() {
  if [ -z "$(docker ps -q -f name=^${KAFKA_CONTAINER}$)" ]; then
    if [ -n "$(docker ps -aq -f name=^${KAFKA_CONTAINER}$)" ]; then
      docker start "$KAFKA_CONTAINER" >/dev/null
    else
      echo "creating $KAFKA_CONTAINER (first run)..."
      docker run -d --name "$KAFKA_CONTAINER" -p "${KAFKA_PORT}:${KAFKA_PORT}" \
        -e KAFKA_NODE_ID=1 \
        -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="PLAINTEXT://0.0.0.0:${KAFKA_PORT},CONTROLLER://0.0.0.0:9093" \
        -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://localhost:${KAFKA_PORT}" \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT" \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9093" \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
        "$KAFKA_IMAGE" >/dev/null
    fi
  fi
  echo -n "waiting for Kafka"
  for _ in $(seq 60); do
    if docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-broker-api-versions.sh \
         --bootstrap-server "localhost:$KAFKA_PORT" >/dev/null 2>&1; then echo " ready"; break; fi
    echo -n "."; sleep 1
  done
  docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "localhost:$KAFKA_PORT" \
    --create --if-not-exists --topic "$TOPIC" --partitions 3 --replication-factor 1 >/dev/null
  echo "topic $TOPIC ready"
}

launch() {  # name script
  nohup "$PY" -u "$2" > "logs/$1.log" 2> "logs/$1.err.log" &
  echo "started $1 (pid $!)"
}

case "${1:-start}" in
  start)
    [ -x "$PY" ] || { echo "missing .venv (created by .devcontainer/post_create.sh)"; exit 1; }
    [ -f keys/rsa_key.p8 ] || { echo "missing keys/rsa_key.p8"; exit 1; }
    stop_scripts
    start_kafka
    launch api streaming/ingestion_api.py
    for _ in $(seq 20); do curl -sf "$API_URL/health" >/dev/null && break; sleep 1; done
    curl -sf "$API_URL/health" && echo || { echo "API did not start:"; tail -20 logs/api.err.log; exit 1; }
    launch consumer streaming/snowflake_consumer.py
    sleep 8
    launch generator streaming/sensor_generator.py
    launch anomaly_detector streaming/anomaly_detector.py
    if grep -q '^TELEGRAM_BOT_TOKEN=.\+' .env 2>/dev/null; then launch telegram_alerter streaming/telegram_alerter.py; fi
    sleep 5
    echo "--- consumer.log"; tail -5 logs/consumer.log || true
    echo "--- generator.log"; tail -3 logs/generator.log || true
    echo "streaming is running; logs in ./logs"
    ;;
  stop)
    stop_scripts
    docker stop "$KAFKA_CONTAINER" >/dev/null 2>&1 && echo "stopped $KAFKA_CONTAINER" || true
    ;;
  status)
    pgrep -af "streaming/[a-z_]+\.py" || echo "no python scripts running"
    docker ps --format '{{.Names}}\t{{.Status}}'
    ;;
  *) echo "usage: $0 start|stop|status"; exit 1 ;;
esac
