"""
## IoT ELT pipeline

Transforms the readings streamed into `IOT_DB.RAW.SENSOR_READINGS` every 30 minutes.

1. **check_new_raw_data** - skips the run when RAW has nothing newer than the final table.
2. **dbt_elt** - the dbt project rendered by Cosmos, one task per node in dependency order:
   source freshness and tests, staging, dimensions, fact, final table, each followed by its tests.
3. **anomaly_report** - summarises the newly loaded readings and alerts on true anomalies.

Models are incremental; `iot_dbt_full_refresh` rebuilds them from scratch.
"""
from __future__ import annotations

import logging
from datetime import timedelta

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sdk import dag, task
from cosmos import DbtTaskGroup
from pendulum import datetime

from include.dbt_config import (
    FINAL_ASSET,
    FINAL_TABLE,
    RAW_TABLE,
    SNOWFLAKE_CONN_ID,
    execution_config,
    profile_config,
    project_config,
    render_config,
)
from include.notifications import notify_failure, send_telegram

log = logging.getLogger(__name__)

WATERMARK_FILTER = "COALESCE(%(wm)s::TIMESTAMP_NTZ, '1900-01-01'::TIMESTAMP_NTZ)"


@dag(
    dag_id="iot_elt_pipeline",
    start_date=datetime(2026, 11, 1, tz="UTC"),
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
    doc_md=__doc__,
    tags=["iot", "dbt", "snowflake", "elt"],
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=20),
        "on_failure_callback": notify_failure,
    },
)
def iot_elt_pipeline():

    @task.short_circuit
    def check_new_raw_data() -> dict | bool:
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        final_exists = hook.get_first(
            "SELECT COUNT(*) FROM IOT_DB.INFORMATION_SCHEMA.TABLES "
            "WHERE TABLE_SCHEMA = 'ANALYTICS' AND TABLE_NAME = 'SENSOR_READINGS_FINAL'"
        )[0]
        watermark = hook.get_first(f'SELECT MAX("TIMESTAMP") FROM {FINAL_TABLE}')[0] if final_exists else None
        watermark = watermark.isoformat() if watermark else None

        new_rows, last_ingested = hook.get_first(
            f"SELECT COUNT(*), MAX(INGESTED_AT) FROM {RAW_TABLE} WHERE TO_TIMESTAMP_NTZ(TS) > {WATERMARK_FILTER}",
            parameters={"wm": watermark},
        )
        log.info("watermark=%s new_raw_rows=%s last_ingested=%s", watermark, new_rows, last_ingested)

        if not new_rows:
            log.warning("No new readings in RAW since %s; skipping the transformation.", watermark)
            return False
        return {"watermark": watermark, "new_raw_rows": int(new_rows)}

    dbt_elt = DbtTaskGroup(
        group_id="dbt_elt",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=render_config,
        operator_args={"install_deps": False},
    )

    @task(outlets=[FINAL_ASSET])
    def anomaly_report(check: dict) -> dict:
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        rows = hook.get_records(
            f"""
            SELECT device_id, client, site,
                   COUNT(*), COUNT_IF(true_anomaly), MIN(temperature), MAX(temperature)
            FROM {FINAL_TABLE}
            WHERE "TIMESTAMP" > {WATERMARK_FILTER}
            GROUP BY 1, 2, 3
            ORDER BY 5 DESC, 1
            """,
            parameters={"wm": check.get("watermark")},
        )
        devices = [
            {"device_id": r[0], "client": r[1], "site": r[2], "readings": r[3],
             "anomalies": r[4], "min_temp": float(r[5]), "max_temp": float(r[6])}
            for r in rows
        ]
        summary = {
            "since": check.get("watermark"),
            "readings": sum(d["readings"] for d in devices),
            "anomalies": sum(d["anomalies"] for d in devices),
            "devices": devices,
        }
        log.info("Run summary: %s", summary)

        flagged = [d for d in devices if d["anomalies"]]
        if flagged:
            lines = "\n".join(
                f"• <code>{d['device_id']}</code> {d['client']} / {d['site']}: {d['anomalies']} readings "
                f"(temp {d['min_temp']}..{d['max_temp']}°C)"
                for d in flagged
            )
            send_telegram(
                "🟠 <b>True anomalies in the latest load</b>\n"
                f"{summary['anomalies']} of {summary['readings']} new readings\n{lines}"
            )
        return summary

    check = check_new_raw_data()
    check >> dbt_elt >> anomaly_report(check)


iot_elt_pipeline()
