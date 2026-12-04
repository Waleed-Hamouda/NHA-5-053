# IoT Cold-Chain Sensor Pipeline

End-to-end data pipeline for cold-chain temperature and humidity sensors: readings are streamed through
Kafka into Snowflake, modelled with dbt into a star schema and an analytics table, and orchestrated with Airflow.

## Architecture

```
 sensor_generator ──HTTP──► ingestion_api ──► Kafka (sensor-readings) ──► snowflake_consumer ──► RAW
                                                   │                                              │
                                                   └──► anomaly_detector ──► Kafka (sensor-alerts)│
                                                                               └──► telegram_alerter
                                                                                                  │
 Airflow  iot_elt_pipeline  (every 30 min)                                                        ▼
   check_new_raw_data ──► dbt (Cosmos): sources ─► STG ─► DWH star schema ─► ANALYTICS ─► anomaly_report
```

| Layer | Schema | Contents |
|---|---|---|
| Raw | `IOT_DB.RAW` | `SENSOR_READINGS`, readings exactly as delivered by Kafka |
| Staging | `IOT_DB.STG` | `stg_sensor_readings`: validated, deduplicated, UTC timestamps |
| Warehouse | `IOT_DB.DWH` | `dim_company`, `dim_location`, `dim_device`, `dim_room`, `dim_date`, `fact_sensor_reading`, `v_sensor_reading_full` |
| Analytics | `IOT_DB.ANALYTICS` | `sensor_readings_final`: one flat row per reading |

A reading is a **true anomaly** when temperature or humidity stays out of range for at least three consecutive
readings. Thresholds are dbt variables in [`dbt/dbt_project.yml`](dbt/dbt_project.yml).

## Tech stack

Python 3.12 · Flask · Apache Kafka 3.7 (KRaft) · Snowflake · dbt Core · Apache Airflow 3 (Astro Runtime) ·
Astronomer Cosmos · Docker · GitHub Codespaces

## Repository structure

```
├── airflow/                       Astro project
│   ├── dags/                      iot_elt_pipeline, iot_dbt_full_refresh
│   ├── include/                   Cosmos/Snowflake settings and Telegram notifications
│   ├── tests/                     DAG integrity and structure tests
│   ├── Dockerfile                 Astro Runtime with an isolated dbt virtualenv
│   └── docker-compose.override.yml  mounts dbt/ and keys/ into the Airflow containers
├── dbt/                           dbt project
│   ├── models/
│   │   ├── _sources.yml           RAW source, freshness and tests
│   │   ├── staging/               STG schema
│   │   ├── warehouse/             DWH star schema
│   │   └── analytics/             ANALYTICS schema
│   ├── macros/
│   ├── tests/                     singular data tests
│   ├── analyses/                  analytical queries
│   └── profiles.yml
├── streaming/                     simulator, ingestion API, generator, consumer, anomaly detection
├── snowflake/setup.sql            warehouse, database, RAW table, key-pair user
├── scripts/                       start/stop scripts (bash and PowerShell), connection check
├── docs/                          project planning, literature review, requirements
├── keys/                          Snowflake private key (git-ignored)
└── .devcontainer/                 GitHub Codespaces environment
```

## Configuration

Snowflake authentication uses a key pair. The private key, `.env` and `airflow/.env` are git-ignored.

| Variable | Description |
|---|---|
| `SNOWFLAKE_ACCOUNT` | account identifier, e.g. `ORGNAME-ACCOUNTNAME` |
| `SNOWFLAKE_USER` | login name |
| `SNOWFLAKE_PRIVATE_KEY_FILE` | `keys/rsa_key.p8` |
| `SNOWFLAKE_ROLE` / `_WAREHOUSE` / `_DATABASE` / `_SCHEMA` | `ACCOUNTADMIN` / `IOT_WH` / `IOT_DB` / `RAW` |
| `KAFKA_SERVERS`, `KAFKA_TOPIC`, `KAFKA_GROUP_ID` | `localhost:19092`, `sensor-readings`, `snowflake-consumer-group` |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` | optional alerting |

See [`.env.example`](.env.example). Airflow reads Snowflake through the `snowflake_default` connection, defined by
`AIRFLOW_CONN_SNOWFLAKE_DEFAULT` in `airflow/.env`; dbt receives it through Cosmos.

### Snowflake setup

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out keys/rsa_key.p8 -nocrypt
openssl rsa -in keys/rsa_key.p8 -pubout -out keys/rsa_key.pub
```

Run [`snowflake/setup.sql`](snowflake/setup.sql) with the public key body, then verify with
`python scripts/check_snowflake_connection.py`.

## Running

### GitHub Codespaces

Repository Codespaces secrets: `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY_B64`
(`base64 -w0 keys/rsa_key.p8`) and optionally `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`.
The devcontainer installs Docker, the Astro CLI and the streaming dependencies, and generates the
credential files from the secrets.

```bash
bash scripts/start_all.sh      # streaming layer + Airflow (UI on port 8080)
cat keys/airflow_passwords.json # Airflow UI logins: admin (admin), team (viewer)
bash scripts/streaming.sh status
bash scripts/stop_all.sh
```

### Local

Requires Docker and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli).

```bash
bash scripts/streaming.sh start          # Windows: scripts\windows\start_streaming.ps1
cd airflow && astro dev start           # Airflow UI on http://localhost:8080
```

### Live demo dashboard

```bash
SNOWFLAKE_PASSWORD='...' .venv/bin/python demo/snowflake_bootstrap.py   # once: setup.sql + key registration
bash demo/start_demo.sh                                                   # everything + dashboard on port 8501
```

The dashboard (`demo/dashboard.py`, `demo/index.html`) reads every stage live: API health and access log, Kafka
offsets and consumer-group lag, the alerts topic, Snowflake RAW/STG/DWH/ANALYTICS, and DAG runs and dbt test tasks
from the Airflow REST API. Its buttons send real requests: invalid readings, a duplicate delivery, a one-reading
spike and a DAG trigger.

### dbt without Airflow

```bash
set -a; . ./.env; set +a
dbt build --project-dir dbt --profiles-dir dbt
dbt docs generate --project-dir dbt --profiles-dir dbt
```

## Orchestration

| DAG | Schedule | Description |
|---|---|---|
| `iot_elt_pipeline` | `*/30 * * * *` | Skips when RAW has no new readings; otherwise runs source freshness and source tests, every dbt model followed by its tests, and an anomaly summary with Telegram notification. One active run at a time. |
| `iot_dbt_full_refresh` | manual | `dbt source freshness` and `dbt build --full-refresh`, used after changing business rules or model columns. |

Every task retries twice and reports failures to Telegram.

## Data quality

* Source: not-null on every column, unique IDs, freshness (warn after 30 minutes, error after 6 hours).
* Staging and warehouse: unique and not-null keys, referential integrity between the fact table and each dimension.
* Analytics: required columns, one row per device and timestamp, row count equal to the fact table.
* Ingestion: the API rejects unknown devices, malformed timestamps and physically impossible values.

```bash
cd airflow && astro dev pytest           # DAG tests
```
