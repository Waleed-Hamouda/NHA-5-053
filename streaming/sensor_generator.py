"""Sensor generator: sends one simulated reading per device per second to the ingestion API."""
from __future__ import annotations

import os
import time

import requests
from dotenv import load_dotenv

from simulator import DEVICES, generate_reading

load_dotenv()

API_URL = os.getenv("API_URL", "http://localhost:8001")
INTERVAL_SECONDS = float(os.getenv("GENERATOR_INTERVAL", "1"))
MAX_PENDING = 1000  # API batch limit; older readings are dropped while the API is down


def send(batch: list[dict]) -> str:
    """Return 'ok', 'drop' (rejected, retrying is useless) or 'retry'."""
    try:
        resp = requests.post(f"{API_URL}/readings/batch", json=batch, timeout=5)
    except requests.RequestException as error:
        print("API unreachable, will retry:", error)
        return "retry"
    if resp.status_code == 202:
        return "ok"
    if 400 <= resp.status_code < 500:
        print("API rejected the batch:", resp.status_code, resp.text[:200])
        return "drop"
    print("API error, will retry:", resp.status_code)
    return "retry"


def run() -> None:
    pending: list[dict] = []
    print(f"Sending readings to {API_URL}")
    try:
        while True:
            pending.extend(generate_reading(device_id, info) for device_id, info in DEVICES.items())
            pending = pending[-MAX_PENDING:]
            result = send(pending)
            if result == "ok":
                print(f"Sent {len(pending)} readings")
            if result in ("ok", "drop"):
                pending = []
            time.sleep(INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print("Generator stopped.")


if __name__ == "__main__":
    run()
