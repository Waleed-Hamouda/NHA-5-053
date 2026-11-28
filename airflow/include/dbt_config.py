"""Shared dbt, Cosmos and Snowflake settings for the IoT DAGs."""
from __future__ import annotations

import os
from pathlib import Path

from airflow.sdk import Asset
from cosmos import ExecutionConfig, InvocationMode, LoadMode, ProfileConfig, ProjectConfig, RenderConfig, SourceRenderingBehavior, TestBehavior
from cosmos.profiles import SnowflakePrivateKeyFilePemProfileMapping

AIRFLOW_HOME = Path(os.getenv("AIRFLOW_HOME", "/usr/local/airflow"))
DBT_PROJECT_PATH = AIRFLOW_HOME / "dbt"
DBT_EXECUTABLE = str(AIRFLOW_HOME / "dbt_venv" / "bin" / "dbt")

SNOWFLAKE_CONN_ID = os.getenv("IOT_SNOWFLAKE_CONN_ID", "snowflake_default")
RAW_TABLE = "IOT_DB.RAW.SENSOR_READINGS"
FINAL_TABLE = "IOT_DB.ANALYTICS.SENSOR_READINGS_FINAL"
FINAL_ASSET = Asset("iot_db.analytics.sensor_readings_final")

project_config = ProjectConfig(dbt_project_path=DBT_PROJECT_PATH, install_dbt_deps=False)

profile_config = ProfileConfig(
    profile_name="iot_pipeline",
    target_name="airflow",
    profile_mapping=SnowflakePrivateKeyFilePemProfileMapping(
        conn_id=SNOWFLAKE_CONN_ID,
        profile_args={"threads": 4},
    ),
)

# dbt lives in its own virtualenv, so Cosmos calls it as a subprocess
execution_config = ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE, invocation_mode=InvocationMode.SUBPROCESS)

render_config = RenderConfig(
    load_method=LoadMode.DBT_LS,
    dbt_executable_path=DBT_EXECUTABLE,
    invocation_mode=InvocationMode.SUBPROCESS,
    test_behavior=TestBehavior.AFTER_EACH,
    source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
    # tests that reference several models run once all of them are built
    should_detach_multiple_parents_tests=True,
    dbt_deps=False,
)
