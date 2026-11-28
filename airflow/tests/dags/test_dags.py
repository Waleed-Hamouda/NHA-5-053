"""DAG integrity and structure tests (run with `astro dev pytest`)."""
import pytest
from airflow.models import DagBag


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(include_examples=False)


def test_no_import_errors(dagbag):
    assert not dagbag.import_errors, dagbag.import_errors


def test_dags_have_tags_and_retries(dagbag):
    for dag_id, dag in dagbag.dags.items():
        assert dag.tags, f"{dag_id} has no tags"
        assert dag.default_args.get("retries", 0) >= 2, f"{dag_id} needs retries >= 2"


def test_elt_pipeline_renders_dbt_models(dagbag):
    dag = dagbag.get_dag("iot_elt_pipeline")
    ids = set(dag.task_ids)
    assert {"check_new_raw_data", "anomaly_report"} <= ids
    for model in ("stg_sensor_readings", "dim_company", "fact_sensor_reading", "sensor_readings_final"):
        assert any(t.startswith(f"dbt_elt.{model}") for t in ids), f"{model} not rendered"
    assert dag.max_active_runs == 1


def test_final_table_runs_after_fact_and_check(dagbag):
    dag = dagbag.get_dag("iot_elt_pipeline")
    final_task = next(t for t in dag.task_ids if t.startswith("dbt_elt.sensor_readings_final"))
    upstream = dag.get_task(final_task).get_flat_relative_ids(upstream=True)
    assert "check_new_raw_data" in upstream
    assert any("fact_sensor_reading" in t for t in upstream)


def test_full_refresh_is_manual(dagbag):
    assert dagbag.get_dag("iot_dbt_full_refresh").timetable.summary in ("None", "")
