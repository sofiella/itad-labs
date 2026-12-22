from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

with DAG(
    dag_id="build_dbt",
    start_date=datetime(2026, 9, 30),
    end_date=datetime(2026, 9, 30),
    schedule="@daily",
    catchup=True,
    max_active_runs=1,
    tags=["lab-08"],
) as dag:
    wait_for_raw = ExternalTaskSensor(
        task_id="wait_for_raw",
        external_dag_id="ingest_raw",
        external_task_id="load_to_raw",
        allowed_states=["success"],
        failed_states=["failed", "upstream_failed"],
        check_existence=True,
        mode="reschedule",
        poke_interval=30,
        timeout=1200,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="""
        set -e
        work=$(mktemp -d)
        trap 'rm -rf "$work"' EXIT
        cp "$PROJECT_ROOT/dbt/dbt_project.yml" "$PROJECT_ROOT/dbt/profiles.yml" "$work/"
        cp -R "$PROJECT_ROOT/dbt/models" "$PROJECT_ROOT/dbt/macros" "$work/"
        cp -R "$PROJECT_ROOT/dbt/tests" "$work/"
        dbt build --project-dir "$work" --profiles-dir "$work" \
            --vars '{"source_ingested_on": "{{ ds }}"}'
        """,
    )

    wait_for_raw >> dbt_build
