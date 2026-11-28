"""
## IoT dbt full refresh

Manually triggered rebuild of every dbt model from RAW (`dbt build --full-refresh`).
Required after changing the business rules in `dbt_project.yml` or a model's columns.
Pause `iot_elt_pipeline` while it runs.
"""
from __future__ import annotations

from datetime import timedelta

from airflow.sdk import dag
from cosmos import InvocationMode
from cosmos.operators.local import DbtBuildLocalOperator, DbtSourceLocalOperator
from pendulum import datetime

from include.dbt_config import DBT_EXECUTABLE, DBT_PROJECT_PATH, FINAL_ASSET, profile_config
from include.notifications import notify_failure

DBT_ARGS = {
    "project_dir": str(DBT_PROJECT_PATH),
    "profile_config": profile_config,
    "dbt_executable_path": DBT_EXECUTABLE,
    "install_deps": False,
    "invocation_mode": InvocationMode.SUBPROCESS,
}


@dag(
    dag_id="iot_dbt_full_refresh",
    start_date=datetime(2026, 11, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    doc_md=__doc__,
    tags=["iot", "dbt", "snowflake", "maintenance"],
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=1),
        "on_failure_callback": notify_failure,
    },
)
def iot_dbt_full_refresh():
    source_freshness = DbtSourceLocalOperator(task_id="dbt_source_freshness", **DBT_ARGS)
    full_build = DbtBuildLocalOperator(
        task_id="dbt_build_full_refresh",
        full_refresh=True,
        outlets=[FINAL_ASSET],
        **DBT_ARGS,
    )
    source_freshness >> full_build


iot_dbt_full_refresh()
