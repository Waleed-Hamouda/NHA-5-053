"""Cold-chain sensor simulator: random-walk readings with occasional injected faults."""
from __future__ import annotations

import random
import time
from datetime import datetime, timedelta, timezone

DEVICES = {
    "DEV001": {"client": "Carffor", "site": "Cairo", "room_id": "R101", "room_type": "Cold Storage"},
    "DEV002": {"client": "Carffor", "site": "Maddi", "room_id": "R102", "room_type": "Cold Storage"},
    "DEV003": {"client": "Nile Foods", "site": "Giza", "room_id": "R201", "room_type": "Cold Storage"},
    "DEV004": {"client": "Nile pahrmcy", "site": "Giza OC", "room_id": "R202", "room_type": "Lab"},
    "DEV005": {"client": "Saudi", "site": "Alex", "room_id": "R301", "room_type": "Butchery"},
}

TEMP_MIN, TEMP_MAX = 2, 8
HUM_MIN, HUM_MAX = 40, 80

FAULT_PROBABILITY = 0.01            # per device and reading
FAULT_DURATION = timedelta(minutes=1)

_state = {
    device_id: {"temperature": random.uniform(TEMP_MIN, TEMP_MAX), "humidity": random.uniform(HUM_MIN, HUM_MAX)}
    for device_id in DEVICES
}
_faults: dict[str, dict] = {}


def _random_fault(now: datetime) -> dict:
    parameter = random.choice(["temperature", "humidity"])
    if parameter == "temperature":
        value = random.choice([random.uniform(TEMP_MIN - 5, TEMP_MIN - 1), random.uniform(TEMP_MAX + 1, TEMP_MAX + 5)])
    else:
        value = random.choice([random.uniform(HUM_MIN - 10, HUM_MIN - 1), random.uniform(HUM_MAX + 1, HUM_MAX + 10)])
    return {"parameter": parameter, "value": round(value, 2), "end_time": now + FAULT_DURATION}


def generate_reading(device_id: str, info: dict) -> dict:
    now = datetime.now(timezone.utc)
    state = _state[device_id]

    state["temperature"] = min(TEMP_MAX, max(TEMP_MIN, state["temperature"] + random.uniform(-0.3, 0.3)))
    state["humidity"] = min(HUM_MAX, max(HUM_MIN, state["humidity"] + random.uniform(-0.8, 0.8)))

    if device_id not in _faults and random.random() < FAULT_PROBABILITY:
        _faults[device_id] = _random_fault(now)

    values = {"temperature": state["temperature"], "humidity": state["humidity"]}
    fault = _faults.get(device_id)
    if fault:
        if now < fault["end_time"]:
            values[fault["parameter"]] = fault["value"]
        else:
            del _faults[device_id]

    return {
        "timestamp": now.isoformat(),
        "device_id": device_id,
        "client": info["client"],
        "site": info["site"],
        "room_type": info["room_type"],
        "temperature": round(values["temperature"], 2),
        "humidity": round(values["humidity"], 2),
    }


if __name__ == "__main__":
    while True:
        for device_id, info in DEVICES.items():
            print(generate_reading(device_id, info))
        time.sleep(1)
