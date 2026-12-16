import json
import re
import time
import uuid
from pathlib import PurePath

from agent.tools.airflow_client import AirflowClient
from agent.tools.hdfs_client import stage_input_file
from agent.tools.pipeline_validator import validate_pipeline_spec

DAG_ID = "lakehouse_agent_pipeline"


def _safe_identifier(value):
    result = re.sub(r"[^a-zA-Z0-9_]", "_", value.lower())
    result = re.sub(r"_+", "_", result).strip("_")

    if not result:
        result = "dataset"

    if result[0].isdigit():
        result = f"dataset_{result}"

    return result[:100]


def execute_via_airflow(
    input_path,
    specification,
    approved,
    inspected_path,
    inspected_sha256,
    timeout_seconds=1800,
    poll_interval=5,
):
    """Stage an inspected input, trigger Airflow, and monitor execution."""

    if approved is not True:
        return {
            "status": "BLOCKED",
            "message": "Pipeline execution requires explicit approval.",
        }

    if not inspected_path or not inspected_sha256:
        return {
            "status": "BLOCKED",
            "message": "Original input inspection details are required.",
        }

    validation = validate_pipeline_spec(specification)

    if validation.get("status") != "PASSED":
        return {
            "status": "BLOCKED",
            "message": "Pipeline specification failed validation.",
            "validation": validation,
        }

    try:
        run_id = f"agent_{uuid.uuid4().hex}"

        staging = stage_input_file(
            input_path=input_path,
            inspected_path=inspected_path,
            expected_sha256=inspected_sha256,
            run_id=run_id,
        )

        if staging.get("status") != "SUCCESS":
            raise RuntimeError("HDFS staging was unsuccessful.")

        client = AirflowClient()
        dag_run_id = f"manual__{run_id}"

        conf = {
            "input_path": staging["hdfs_path"],
            "expected_sha256": staging["sha256"],
            "run_id": run_id,
            "spec_json": json.dumps(specification),
        }

        client.trigger_dag(
            dag_id=DAG_ID,
            dag_run_id=dag_run_id,
            conf=conf,
        )

        print(f"Airflow DAG triggered: {DAG_ID}")
        print(f"Airflow run ID: {dag_run_id}")

        deadline = time.monotonic() + timeout_seconds

        while time.monotonic() < deadline:
            run = client.get_dag_run(DAG_ID, dag_run_id)
            state = run.get("state")

            print(f"Airflow execution state: {state}")

            if state == "success":
                dataset_name = _safe_identifier(PurePath(input_path).stem)

                prefix = f"{dataset_name}_{_safe_identifier(run_id)}"

                return {
                    "status": "SUCCESS",
                    "message": "Airflow and Spark pipeline completed successfully.",
                    "run_id": run_id,
                    "dag_id": DAG_ID,
                    "dag_run_id": dag_run_id,
                    "input_path": staging["hdfs_path"],
                    "input_sha256": staging["sha256"],
                    "airflow_state": state,
                    "bronze_path": f"lakehouse.default.bronze_{prefix}",
                    "silver_path": f"lakehouse.default.silver_{prefix}",
                    "gold_path": f"lakehouse.default.gold_{prefix}",
                }

            if state in ("failed", "canceled"):
                return {
                    "status": "FAILED",
                    "message": f"Airflow pipeline finished with state: {state}",
                    "run_id": run_id,
                    "dag_id": DAG_ID,
                    "dag_run_id": dag_run_id,
                    "input_path": staging["hdfs_path"],
                    "airflow_state": state,
                }

            time.sleep(poll_interval)

        return {
            "status": "FAILED",
            "message": (
                f"Timed out after {timeout_seconds} seconds. "
                "The Airflow run may still be active; check Airflow before retrying."
            ),
            "run_id": run_id,
            "dag_id": DAG_ID,
            "dag_run_id": dag_run_id,
            "input_path": staging["hdfs_path"],
            "airflow_state": "timeout",
        }

    except Exception as error:
        return {
            "status": "FAILED",
            "message": f"Airflow execution error: {error}",
        }
