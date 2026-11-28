"""Ingestion API: validates sensor readings received over HTTP and publishes them to Kafka."""
from __future__ import annotations

import json
import os
import threading
from datetime import datetime

from dotenv import load_dotenv
from flask import Flask, jsonify, request
from kafka import KafkaProducer
from kafka.errors import KafkaError

from simulator import DEVICES

load_dotenv()

KAFKA_SERVERS = os.getenv("KAFKA_SERVERS", "localhost:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor-readings")
API_PORT = int(os.getenv("API_PORT", "8001"))
MAX_BATCH = 1000

REQUIRED = ("timestamp", "device_id", "client", "site", "temperature", "humidity")
ALLOWED = REQUIRED + ("room_type",)

app = Flask(__name__)
_producer: KafkaProducer | None = None
_lock = threading.Lock()


def validate(reading) -> str | None:
    """Return an error message, or None when the reading is valid."""
    if not isinstance(reading, dict):
        return "each reading must be a JSON object"
    missing = [f for f in REQUIRED if f not in reading]
    if missing:
        return f"missing fields: {', '.join(missing)}"
    if reading["device_id"] not in DEVICES:
        return f"unknown device: {reading['device_id']}"
    try:
        datetime.fromisoformat(str(reading["timestamp"]).replace("Z", "+00:00"))
    except ValueError:
        return "timestamp must be ISO 8601, e.g. 2026-10-17T11:24:55+00:00"
    for field, low, high in (("temperature", -50, 100), ("humidity", 0, 100)):
        value = reading[field]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return f"{field} must be a number"
        if not low <= value <= high:
            return f"{field} must be between {low} and {high}"
    return None


def get_producer() -> KafkaProducer:
    global _producer
    with _lock:
        if _producer is None:
            _producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
            )
        return _producer


def publish(readings: list[dict]) -> None:
    producer = get_producer()
    # keyed by device so each device's readings stay ordered within one partition
    futures = [
        producer.send(KAFKA_TOPIC, key=r["device_id"], value={k: r[k] for k in ALLOWED if k in r})
        for r in readings
    ]
    for future in futures:
        future.get(timeout=10)


def handle(readings: list):
    for index, reading in enumerate(readings):
        error = validate(reading)
        if error:
            return jsonify(error=error, index=index), 400
    try:
        publish(readings)
    except KafkaError as error:
        return jsonify(error=f"Kafka is not available: {error}"), 503
    return jsonify(status="accepted", count=len(readings)), 202


@app.get("/health")
def health():
    try:
        kafka_ok = bool(get_producer().bootstrap_connected())
    except KafkaError:
        kafka_ok = False
    return jsonify(api="ok", kafka=kafka_ok, topic=KAFKA_TOPIC, servers=KAFKA_SERVERS)


@app.post("/readings")
def post_reading():
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify(error="send one reading as a JSON object"), 400
    return handle([body])


@app.post("/readings/batch")
def post_batch():
    body = request.get_json(silent=True)
    if not isinstance(body, list) or not body:
        return jsonify(error="send a non-empty JSON list of readings"), 400
    if len(body) > MAX_BATCH:
        return jsonify(error=f"at most {MAX_BATCH} readings per request"), 400
    return handle(body)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=API_PORT)
