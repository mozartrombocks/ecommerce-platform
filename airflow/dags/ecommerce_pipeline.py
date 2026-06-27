"""
E-Commerce Data Platform pipeline DAG.

Orchestrates: Kafka ingestion -> dbt transformation (staging -> intermediate -> marts)
Runs on a schedule; each run is idempotent because the underlying ingestion and transformation steps were built
to be safely re-run.
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator

from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

DBT_PROJECT_PATH = Path("/usr/local/airflow/include/dbt_ecommerce")

default_args = {
    "owner": "mo",
    "retries": 2,  # best practice for dbt-running tasks
    "retry_delay": timedelta(minutes=2),
}

# Cosmos profile config - tells Cosmos how to connect dbt to Snowflake,
# reusing the Airflow Connection (airflow/.env) instead of a separate profiles.yml
profile_config = ProfileConfig(
    profile_name="ecommerce",
    target_name="dev",
    profile_mapping=SnowflakeUserPasswordProfileMapping(
        conn_id="snowflake_default",
        profile_args={
            "database": "ecommerce",
            "schema": "analytics",
            "warehouse": "ecommerce_wh",
        },
    ),
)

execution_config = ExecutionConfig(
    dbt_executable_path="/usr/local/airflow/dbt_venv/bin/dbt",
)

project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
)


def run_kafka_ingestion_window(**context):
    """
    Runs the Kafka consumer for a bounded window rather than indefinitely. In production this would likely
    be a long-running separate service; for this project, Airflow triggers a time-boxed consume cycle so
    each DAG run ingests whatever has accumulated on the topic since the last run.
    """
    import subprocess

    result = subprocess.run(
        ["python", "/usr/local/airflow/include/consumer/load_to_snowflake.py", "--max-runtime-seconds", "60"],
        capture_output=True,
        text=True,
    )
    print(result.stdout)
    if result.returncode != 0:
        raise RuntimeError(f"Kafka ingestion failed:\n{result.stderr}")


with DAG(
    dag_id = "ecommerce_pipeline",
    description = "Kafka -> Snowflake -> dbt pipeline for the E-Commerce Data Platform",
    default_args = default_args,
    schedule = "@hourly",  # adjust cadence as appropriate
    start_date = datetime(2026, 1, 1),
    catchup = False,
    tags = ["ecommerce", "kafka", "dbt", "snowflake"],
) as dag:

        start = EmptyOperator(task_id = "start")

        ingest_kafka_events = PythonOperator(
        task_id = "ingest_kafka_events",
        python_callable = run_kafka_ingestion_window,
    )

        transform_dbt = DbtTaskGroup(
        group_id = "transform_dbt",
        project_config = project_config,
        profile_config = profile_config,
        execution_config = execution_config,
        operator_args = {"install_deps": True},
    )

        end = EmptyOperator(task_id = "end")

        start >> ingest_kafka_events >> transform_dbt >> end
