"""Live demo dashboard: reads every stage of the running pipeline and serves it on port 8501.

Sources: the ingestion API, Kafka (topics, offsets, consumer-group lag), Snowflake (RAW, STG, DWH, ANALYTICS),
the Airflow REST API and the streaming logs. Run from the repository root:  .venv/bin/python demo/dashboard.py
"""
from __future__ import annotations

import collections
import json
import os
import re
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests
import snowflake.connector
from dotenv import load_dotenv
from flask import Flask, jsonify, request, send_from_directory
from kafka import KafkaConsumer, TopicPartition

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")
sys.path.insert(0, str(ROOT / "streaming"))
from simulator import DEVICES  # noqa: E402

KAFKA = os.getenv("KAFKA_SERVERS", "localhost:19092")
API = os.getenv("API_URL", "http://127.0.0.1:8001")
AIRFLOW = os.getenv("AIRFLOW_URL", "http://localhost:8080")
DAG_ID = "iot_elt_pipeline"
TOPICS = ("sensor-readings", "sensor-alerts")
GROUPS = ("snowflake-consumer-group", "anomaly-detector-group", "telegram-alerter-group")
LOGS = ROOT / "logs"
SNOWFLAKE_EVERY = 15      # seconds between Snowflake refreshes while someone is watching
IDLE_AFTER = 60           # stop querying Snowflake when nobody has opened the page for this long

state: dict = {"started": time.time()}
lock = threading.Lock()
last_view = {"t": 0.0}
wake = threading.Event()


def put(key, value):
    with lock:
        state[key] = value


def trace_update(step, value):
    """Record a step of the followed reading's journey (first time only)."""
    with lock:
        tr = state.get("trace")
        if tr and step not in tr:
            tr[step] = value


def trace_get():
    with lock:
        return dict(state["trace"]) if state.get("trace") else None


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def tail(path: Path, n: int) -> list[str]:
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            f.seek(max(0, f.tell() - 200_000))
            return f.read().decode("utf-8", "replace").splitlines()[-n:]
    except OSError:
        return []


# ---------------------------------------------------------------- Kafka
def kafka_loop():
    readings = collections.deque(maxlen=40)
    alerts = collections.deque(maxlen=30)
    rate = collections.deque()
    consumer = None
    lookups: dict = {}
    assigned: set = set()
    last_meta = 0.0
    while True:
        try:
            if consumer is None:
                consumer = KafkaConsumer(bootstrap_servers=KAFKA, group_id=None, enable_auto_commit=False,
                                         value_deserializer=lambda v: json.loads(v.decode("utf-8")))
                # one idle consumer per group, used only to read its committed offsets (it never joins the group)
                lookups = {g: KafkaConsumer(bootstrap_servers=KAFKA, group_id=g, enable_auto_commit=False) for g in GROUPS}
                assigned = set()
            if time.time() - last_meta > 5:
                last_meta = time.time()
                tps = {TopicPartition(t, p) for t in TOPICS for p in (consumer.partitions_for_topic(t) or [])}
                if tps != assigned:
                    new = tps - assigned
                    consumer.assign(list(tps))
                    ends = consumer.end_offsets(list(new))
                    for tp in new:  # show the last few messages that already exist
                        consumer.seek(tp, max(0, ends[tp] - (10 if tp.topic == "sensor-alerts" else 3)))
                    assigned = tps
                ends = consumer.end_offsets(list(assigned)) if assigned else {}
                topics = {}
                for t in TOPICS:
                    parts = sorted(tp.partition for tp in assigned if tp.topic == t)
                    topics[t] = {"partitions": [{"p": p, "end": ends.get(TopicPartition(t, p), 0)} for p in parts]}
                groups = {}
                for g, look in lookups.items():
                    topic = "sensor-alerts" if g == "telegram-alerter-group" else "sensor-readings"
                    groups[g] = []
                    for tp in sorted(t for t in assigned if t.topic == topic):
                        c = look.committed(tp)
                        if c is not None:
                            groups[g].append({"topic": tp.topic, "p": tp.partition, "committed": c, "lag": max(0, ends.get(tp, c) - c)})
                put("kafka", {"ok": True, "topics": topics, "groups": groups, "at": now_iso()})
                tr = trace_get()
                if tr and "alert" in tr and "telegram" not in tr:  # delivered once the alerter committed past it
                    a = tr["alert"]
                    if any(x["topic"] == "sensor-alerts" and x["p"] == a["p"] and x["committed"] > a["o"] for x in groups["telegram-alerter-group"]):
                        trace_update("telegram", {"at": now_iso(), "group": "telegram-alerter-group"})
            batch = consumer.poll(timeout_ms=500)
            for tp, msgs in batch.items():
                for m in msgs:
                    item = {"topic": tp.topic, "p": tp.partition, "o": m.offset, "key": m.key.decode() if m.key else None, "v": m.value}
                    tr = trace_get()
                    if tp.topic == "sensor-readings":
                        readings.append(item)
                        rate.append(time.time())
                        if tr and m.value.get("device_id") == tr["device"] and m.value.get("timestamp") == tr["ts"]:
                            trace_update("kafka", {"p": tp.partition, "o": m.offset, "at": now_iso()})
                    else:
                        alerts.append(item)
                        if tr and m.value.get("device_id") == tr["device"] and m.value.get("reading_timestamp") == tr["ts"]:
                            trace_update("alert", {"p": tp.partition, "o": m.offset, "at": now_iso(), **m.value})
            while rate and rate[0] < time.time() - 10:
                rate.popleft()
            put("messages", {"readings": list(readings), "alerts": list(alerts), "per_sec": round(len(rate) / 10, 1)})
        except Exception as e:  # Kafka down or restarting
            put("kafka", {"ok": False, "error": str(e)[:300], "at": now_iso()})
            for c in [consumer, *lookups.values()]:
                try:
                    c and c.close()
                except Exception:
                    pass
            consumer, lookups = None, {}
            time.sleep(3)


# ---------------------------------------------------------------- processes, API, logs
SERVICES = ("ingestion_api", "sensor_generator", "snowflake_consumer", "anomaly_detector", "telegram_alerter")
ANSI = re.compile(r"\x1b\[[0-9;]*m")
ACCESS = re.compile(r'\[(?P<t>[^\]]+)\] "(?P<m>GET|POST) (?P<path>\S+) [^"]*" (?P<code>\d{3})')


def system_loop():
    while True:
        try:
            ps = subprocess.run(["pgrep", "-af", "streaming/"], capture_output=True, text=True).stdout
            services = {s: (s + ".py") in ps for s in SERVICES}
            dk = subprocess.run(["docker", "ps", "--format", "{{.Names}}\t{{.Status}}"], capture_output=True, text=True).stdout
            containers = [dict(zip(("name", "status"), line.split("\t", 1))) for line in dk.splitlines() if line]
            try:
                health = requests.get(API + "/health", timeout=3).json()
            except Exception as e:
                health = {"api": "down", "error": str(e)[:200]}
            lines = (ANSI.sub("", l) for l in tail(LOGS / "api.err.log", 400))  # werkzeug colours non-200 lines
            access = [m.groupdict() for m in (ACCESS.search(l) for l in lines) if m]
            codes = collections.Counter(a["code"] for a in access if a["m"] == "POST")
            put("system", {
                "services": services, "containers": containers, "health": health,
                "api_requests": access[-10:], "api_codes": codes,
                "logs": {n: tail(LOGS / f"{n}.log", 8) for n in ("generator", "consumer", "anomaly_detector", "telegram_alerter")},
                "at": now_iso()})
        except Exception as e:
            put("system", {"error": str(e)[:300], "at": now_iso()})
        time.sleep(2)


# ---------------------------------------------------------------- Snowflake
SQL = {
    "raw": """SELECT COUNT(*) AS rows_, COUNT(DISTINCT DEVICE_ID||TS) AS distinct_, MAX(INGESTED_AT) AS last_ingested,
                     DATEDIFF('second', MAX(INGESTED_AT), SYSDATE()) AS age_sec FROM IOT_DB.RAW.SENSOR_READINGS""",
    "raw_last": """SELECT ID, TS, DEVICE_ID, CLIENT, SITE, ROOM_TYPE, TEMPERATURE, HUMIDITY, KAFKA_OFFSET, INGESTED_AT
                   FROM IOT_DB.RAW.SENSOR_READINGS ORDER BY ID DESC LIMIT 10""",
    "raw_dups": """SELECT r.ID, r.TS, r.DEVICE_ID, r.TEMPERATURE, r.HUMIDITY, r.KAFKA_OFFSET FROM IOT_DB.RAW.SENSOR_READINGS r
                   QUALIFY COUNT(*) OVER (PARTITION BY r.DEVICE_ID, r.TS) > 1 ORDER BY r.ID DESC LIMIT 6""",
    "stg": "SELECT COUNT(*) AS rows_, MAX(READING_TIMESTAMP) AS last_ts FROM IOT_DB.STG.STG_SENSOR_READINGS",
    "stg_last": """SELECT READING_ID, READING_TIMESTAMP, DEVICE_ID, CLIENT, SITE, ROOM_TYPE, TEMPERATURE, HUMIDITY
                   FROM IOT_DB.STG.STG_SENSOR_READINGS ORDER BY READING_ID DESC LIMIT 6""",
    "dim_company": "SELECT CLIENT_ID, CLIENT FROM IOT_DB.DWH.DIM_COMPANY ORDER BY 1",
    "dim_location": "SELECT LOCATION_ID, LOCATION FROM IOT_DB.DWH.DIM_LOCATION ORDER BY 1",
    "dim_device": "SELECT DEVICE_ID, DEVICE FROM IOT_DB.DWH.DIM_DEVICE ORDER BY 1",
    "dim_room": "SELECT ROOM_ID, ROOM FROM IOT_DB.DWH.DIM_ROOM ORDER BY 1",
    "dim_date": "SELECT COUNT(*) AS days_, MIN(FULL_DATE) AS first_, MAX(FULL_DATE) AS last_ FROM IOT_DB.DWH.DIM_DATE",
    "fact": "SELECT COUNT(*) AS rows_, COUNT_IF(TRUE_ANOMALY) AS anomalies, MAX(READING_TIMESTAMP) AS last_ts FROM IOT_DB.DWH.FACT_SENSOR_READING",
    "final": "SELECT COUNT(*) AS rows_, COUNT_IF(TRUE_ANOMALY) AS anomalies, COUNT(DISTINCT DEVICE_ID) AS devices, MAX(\"TIMESTAMP\") AS last_ts FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL",
    "per_device": """SELECT DEVICE_ID, CLIENT, SITE, ROOM_TYPE, COUNT(*) AS readings, COUNT_IF(TRUE_ANOMALY) AS anomalies,
                            ROUND(100 * COUNT_IF(TRUE_ANOMALY) / COUNT(*), 2) AS pct
                     FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL GROUP BY 1, 2, 3, 4 ORDER BY 1""",
    "per_client": """SELECT CLIENT, SITE, COUNT(*) AS readings, ROUND(100 * COUNT_IF(NOT TRUE_ANOMALY) / COUNT(*), 2) AS pct_normal
                     FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL GROUP BY 1, 2 ORDER BY pct_normal""",
    "incidents": """WITH x AS (SELECT DEVICE_ID, "TIMESTAMP" AS ts, TEMPERATURE, HUMIDITY, TRUE_ANOMALY,
                        LAG(TRUE_ANOMALY) OVER (PARTITION BY DEVICE_ID ORDER BY "TIMESTAMP") AS prev
                        FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL),
                    y AS (SELECT *, SUM(IFF(TRUE_ANOMALY AND NOT COALESCE(prev, FALSE), 1, 0))
                        OVER (PARTITION BY DEVICE_ID ORDER BY ts ROWS UNBOUNDED PRECEDING) AS event_no FROM x)
                    SELECT DEVICE_ID, MIN(ts) AS started_at, MAX(ts) AS ended_at, DATEDIFF('second', MIN(ts), MAX(ts)) AS duration_sec,
                           COUNT(*) AS readings, MIN(TEMPERATURE) AS min_temp, MAX(TEMPERATURE) AS max_temp,
                           MIN(HUMIDITY) AS min_hum, MAX(HUMIDITY) AS max_hum
                    FROM y WHERE TRUE_ANOMALY GROUP BY DEVICE_ID, event_no ORDER BY started_at DESC LIMIT 6""",
}
WINDOW_SQL = """SELECT f.READING_TIMESTAMP, f.DEVICE_ID AS DEVICE_KEY, d.DEVICE, f.TEMPERATURE, f.HUMIDITY,
       (f.TEMPERATURE < 2 OR f.TEMPERATURE > 8 OR f.HUMIDITY < 40 OR f.HUMIDITY > 80) AS OUT_OF_RANGE,
       f.TRUE_ANOMALY, f.TEMP_CHANGE, f.TEMP_RATE_PER_MIN, f.DAILY_AVG_TEMP
FROM IOT_DB.DWH.FACT_SENSOR_READING f JOIN IOT_DB.DWH.DIM_DEVICE d ON d.DEVICE_ID = f.DEVICE_ID
WHERE d.DEVICE = %(dev)s AND f.READING_TIMESTAMP >= DATEADD('second', -4, %(start)s::TIMESTAMP_NTZ)
ORDER BY f.READING_TIMESTAMP LIMIT 10"""


def jsonable(v):
    if isinstance(v, datetime):
        return v.isoformat(sep=" ", timespec="seconds")
    if hasattr(v, "is_finite"):  # Decimal
        return float(v)
    return v


def rows(cur, sql, params=None):
    cur.execute(sql, params or {})
    cols = [c[0].rstrip("_").lower() for c in cur.description]
    return [{c: jsonable(v) for c, v in zip(cols, r)} for r in cur.fetchall()]


TRACE_SQL = {
    "raw": "SELECT ID, KAFKA_OFFSET, INGESTED_AT FROM IOT_DB.RAW.SENSOR_READINGS WHERE DEVICE_ID = %(d)s AND TS = %(ts)s",
    "stg": """SELECT READING_ID, READING_TIMESTAMP, TEMPERATURE FROM IOT_DB.STG.STG_SENSOR_READINGS
              WHERE DEVICE_ID = %(d)s AND READING_TIMESTAMP = TO_TIMESTAMP_NTZ(%(ts)s)""",
    "fact": """SELECT f.READING_ID, f.DATE_ID, f.CLIENT_ID, f.LOCATION_ID, f.DEVICE_ID AS DEVICE_KEY, f.ROOM_ID,
                      f.TEMPERATURE, f.TEMP_CHANGE, f.TRUE_ANOMALY
               FROM IOT_DB.DWH.FACT_SENSOR_READING f JOIN IOT_DB.DWH.DIM_DEVICE d ON d.DEVICE_ID = f.DEVICE_ID
               WHERE d.DEVICE = %(d)s AND f.READING_TIMESTAMP = TO_TIMESTAMP_NTZ(%(ts)s)""",
    "final": """SELECT "TIMESTAMP", CLIENT, SITE, ROOM_TYPE, TEMPERATURE, HUMIDITY, TRUE_ANOMALY
                FROM IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL WHERE DEVICE_ID = %(d)s AND "TIMESTAMP" = TO_TIMESTAMP_NTZ(%(ts)s)""",
}


def trace_snowflake(cur):
    tr = trace_get()
    if not tr:
        return
    for step, sql in TRACE_SQL.items():
        if step in tr:
            continue
        found = rows(cur, sql, {"d": tr["device"], "ts": tr["ts"]})
        if not found:
            break  # each layer is filled from the one before it
        trace_update(step, {"at": now_iso(), "row": found[0]})


def snowflake_loop():
    con = None
    while True:
        tr = trace_get()
        wake.wait(5 if tr and "final" not in tr else SNOWFLAKE_EVERY)
        wake.clear()
        if time.time() - last_view["t"] > IDLE_AFTER:
            continue  # nobody is watching: let the warehouse suspend
        try:
            if con is None:
                con = snowflake.connector.connect(
                    account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
                    private_key_file=os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"], role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
                    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "IOT_WH"), database="IOT_DB",
                    session_parameters={"TIMEZONE": "UTC", "QUERY_TAG": "demo-dashboard"})
            cur = con.cursor()
            out, missing = {}, []
            for name, sql in SQL.items():
                try:
                    out[name] = rows(cur, sql)
                except snowflake.connector.errors.ProgrammingError as e:
                    if "does not exist" in str(e):
                        missing.append(name)
                        out[name] = None
                    else:
                        raise
            if out.get("incidents"):
                i = out["incidents"][0]
                out["window"] = {"device": i["device_id"], "rows": rows(cur, WINDOW_SQL, {"dev": i["device_id"], "start": i["started_at"]})}
            put("snowflake", {"ok": True, "data": out, "missing": missing, "at": now_iso()})
            trace_snowflake(cur)
        except Exception as e:
            put("snowflake", {"ok": False, "error": str(e)[:400], "at": now_iso()})
            try:
                con and con.close()
            except Exception:
                pass
            con = None


# ---------------------------------------------------------------- Airflow
class Airflow:
    def __init__(self):
        self.token = None

    def _login(self):
        pw = json.loads((ROOT / "keys" / "airflow_passwords.json").read_text())["admin"]
        r = requests.post(AIRFLOW + "/auth/token", json={"username": "admin", "password": pw}, timeout=10)
        r.raise_for_status()
        self.token = r.json()["access_token"]

    def call(self, method, path, **kw):
        for attempt in (1, 2):
            if not self.token:
                self._login()
            r = requests.request(method, AIRFLOW + "/api/v2" + path, headers={"Authorization": "Bearer " + self.token}, timeout=15, **kw)
            if r.status_code == 401 and attempt == 1:
                self.token = None
                continue
            r.raise_for_status()
            return r.json() if r.content else {}


af = Airflow()


def airflow_loop():
    while True:
        try:
            dag = af.call("GET", f"/dags/{DAG_ID}")
            total = af.call("GET", f"/dags/{DAG_ID}/dagRuns", params={"limit": 1})["total_entries"]
            runs = af.call("GET", f"/dags/{DAG_ID}/dagRuns", params={"limit": 6, "offset": max(0, total - 6)})["dag_runs"]
            runs.sort(key=lambda r: r.get("run_after") or r.get("logical_date") or "", reverse=True)
            tasks, report = [], None
            if runs:
                rid = quote(runs[0]["dag_run_id"], safe="")
                tis = af.call("GET", f"/dags/{DAG_ID}/dagRuns/{rid}/taskInstances", params={"limit": 200})["task_instances"]
                tasks = [{"id": t["task_id"], "state": t["state"], "start": t.get("start_date"), "end": t.get("end_date")} for t in tis]
                for r in runs:  # latest anomaly_report summary
                    try:
                        x = af.call("GET", f"/dags/{DAG_ID}/dagRuns/{quote(r['dag_run_id'], safe='')}/taskInstances/anomaly_report/xcomEntries/return_value")
                        report = {"run": r["dag_run_id"], "value": x.get("value")}
                        break
                    except Exception:
                        continue
            put("airflow", {"ok": True, "paused": dag.get("is_paused"), "next": dag.get("next_dagrun_run_after") or dag.get("next_dagrun_logical_date"),
                            "runs": [{"id": r["dag_run_id"], "state": r["state"], "type": r.get("run_type"), "start": r.get("start_date"),
                                      "end": r.get("end_date")} for r in runs], "tasks": tasks, "report": report, "at": now_iso()})
        except Exception as e:
            put("airflow", {"ok": False, "error": str(e)[:300], "at": now_iso()})
        time.sleep(3)


# ---------------------------------------------------------------- web
app = Flask(__name__, static_folder=None)


@app.get("/")
def index():
    return send_from_directory(Path(__file__).parent, "index.html")


@app.get("/api/state")
def get_state():
    if time.time() - last_view["t"] > IDLE_AFTER:
        wake.set()
    last_view["t"] = time.time()
    with lock:
        return jsonify(state)


def reading(device="DEV001", **over):
    base = {"timestamp": datetime.now(timezone.utc).isoformat(), "device_id": device, "client": "Carffor", "site": "Cairo",
            "room_type": "Cold Storage", "temperature": 5.0, "humidity": 60.0}
    base.update(over)
    return base


def pick_device() -> str:
    """A device whose latest temperature is at most 8 °C.

    The detector clears TEMP_HIGH on every in-range temperature, so such a device has no active TEMP_HIGH and
    the followed reading is guaranteed to raise one (a device in a high-temperature fault would be in cooldown).
    """
    with lock:
        msgs = state.get("messages") or {}
    latest = {m["key"]: m["v"] for m in msgs.get("readings", [])}
    ok = [d for d in sorted(DEVICES) if d in latest and latest[d]["temperature"] <= 8]
    calm = [d for d in ok if 2 <= latest[d]["temperature"] and 40 <= latest[d]["humidity"] <= 80]
    return (calm or ok or ["DEV001"])[0]


BAD = {
    "unknown": reading(device="DEV999"),
    "humidity": reading(device="DEV002", site="Maddi", humidity=140),
    "timestamp": reading(timestamp="17/10/2026 11:24"),
    "missing": {k: v for k, v in reading().items() if k != "temperature"},
}


@app.post("/api/action")
def action():
    body = request.get_json(silent=True) or {}
    kind = body.get("kind")
    try:
        if kind == "bad":
            payload = BAD[body.get("case", "unknown")]
            r = requests.post(API + "/readings", json=payload, timeout=10)
            return jsonify(sent=payload, status=r.status_code, response=r.json())
        if kind == "duplicate":  # the same reading delivered twice, as a producer retry would
            payload = reading(device="DEV001", temperature=5.5, humidity=58.0)
            codes = [requests.post(API + "/readings", json=payload, timeout=10).status_code for _ in range(2)]
            return jsonify(sent=payload, status=codes)
        if kind == "spike":  # one out-of-range reading: real-time alert, but not a true anomaly
            payload = reading(device="DEV005", client="Saudi", site="Alex", room_type="Butchery", temperature=12.4, humidity=62.0)
            r = requests.post(API + "/readings", json=payload, timeout=10)
            return jsonify(sent=payload, status=r.status_code, response=r.json())
        if kind == "trace":  # one out-of-range reading, followed through every layer
            device = pick_device()
            info = DEVICES[device]
            payload = reading(device=device, client=info["client"], site=info["site"], room_type=info["room_type"],
                              temperature=12.4, humidity=62.0)
            put("trace", {"device": device, "ts": payload["timestamp"], "reading": payload, "sent_at": now_iso()})
            r = requests.post(API + "/readings", json=payload, timeout=10)
            trace_update("api", {"at": now_iso(), "status": r.status_code, "body": r.json()})
            last_view["t"] = time.time()
            wake.set()
            return jsonify(sent=payload, status=r.status_code, response=r.json())
        if kind == "trigger":
            af.call("PATCH", f"/dags/{DAG_ID}", json={"is_paused": False})
            run = af.call("POST", f"/dags/{DAG_ID}/dagRuns", json={"logical_date": None, "note": "triggered from the demo dashboard"})
            return jsonify(run_id=run.get("dag_run_id"), state=run.get("state"))
        return jsonify(error="unknown action"), 400
    except Exception as e:
        return jsonify(error=str(e)[:300]), 502


if __name__ == "__main__":
    for target in (kafka_loop, system_loop, snowflake_loop, airflow_loop):
        threading.Thread(target=target, daemon=True).start()
    app.run(host="0.0.0.0", port=int(os.getenv("DEMO_PORT", "8501")), threaded=True)
