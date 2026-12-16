import json
import re
from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)


def validate_pipeline_request(**context):
    dag_run = context["dag_run"]
    conf = dag_run.conf or {}

    required = (
        "input_path",
        "expected_sha256",
        "run_id",
        "spec_json",
    )

    missing = [key for key in required if not conf.get(key)]

    if missing:
        raise ValueError(f"Missing required DAG configuration: {missing}")

    if not conf["input_path"].startswith("hdfs://"):
        raise ValueError("input_path must be an HDFS URI.")

    if not re.fullmatch(
        r"[a-fA-F0-9]{64}",
        conf["expected_sha256"],
    ):
        raise ValueError("Invalid SHA-256 format.")

    if not isinstance(conf["run_id"], str):
        raise ValueError("run_id must be a string.")

    specification = json.loads(conf["spec_json"])

    if not isinstance(specification, dict):
        raise ValueError("Pipeline specification must be a JSON object.")

    print("PASS: Airflow pipeline request validated.")


with DAG(
    dag_id="lakehouse_agent_pipeline",
    description="Execute an approved Medallion pipeline using Spark, Iceberg and HDFS",
    start_date=datetime(2026, 12, 16, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["lakehouse", "agent", "spark", "iceberg", "hdfs"],
) as dag:

    validate_request = PythonOperator(
        task_id="validate_pipeline_request",
        python_callable=validate_pipeline_request,
    )

    execute_lakehouse_pipeline = SparkSubmitOperator(
        task_id="execute_lakehouse_pipeline",
        conn_id="spark_default",
        application="/opt/airflow/jobs/lakehouse_pipeline_job.py",
        name="Lakehouse-Agent-Pipeline",
        deploy_mode="client",
        verbose=True,
        application_args=[
            "--input-path",
            "{{ dag_run.conf['input_path'] }}",
            "--expected-sha256",
            "{{ dag_run.conf['expected_sha256'] }}",
            "--run-id",
            "{{ dag_run.conf['run_id'] }}",
            "--spec-json",
            "{{ dag_run.conf['spec_json'] }}",
        ],
        conf={
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.driver.port": "7078",
            "spark.blockManager.port": "7079",
            "spark.executor.cores": "1",
            "spark.executor.instances": "1",
            "spark.executor.memory": "1g",
        },
    )

    validate_request >> execute_lakehouse_pipeline
