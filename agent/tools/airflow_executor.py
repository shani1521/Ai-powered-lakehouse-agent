import json
import re
import time
import uuid
from pathlib import PurePath

from agent.tools.airflow_client import AirflowClient
from agent.tools.hdfs_client import stage_input_file
from agent.tools.pipeline_validator import validate_pipeline_spec

DAG_ID = "lakehouse_agent_pipeline"
TASK_ID = "execute_lakehouse_pipeline"


def _safe_identifier(value):
    result = re.sub(r"[^a-zA-Z0-9_]", "_", value.lower())
    result = re.sub(r"_+", "_", result).strip("_")

    if not result:
        result = "dataset"

    if result[0].isdigit():
        result = f"dataset_{result}"

    return result[:100]


def _extract_log_markers(log_response, marker):
    """Extract a JSON object following a marker in Airflow task logs."""
    if not isinstance(log_response, dict):
        return None

    content = log_response.get("content", [])
    if not isinstance(content, list):
        return None

    for item in content:
        if isinstance(item, str):
            log_line = item
        elif isinstance(item, dict):
            log_line = item.get("event", "")
        else:
            continue

        if not isinstance(log_line, str) or marker not in log_line:
            continue

        payload = log_line.split(marker, 1)[1].strip()

        try:
            result = json.loads(payload)
        except json.JSONDecodeError:
            continue

        if isinstance(result, dict):
            return result

    return None


def _extract_data_quality_report(log_response):
    """Extract the structured data quality report."""
    return _extract_log_markers(
        log_response,
        "LAKEHOUSE_DATA_QUALITY_RESULT=",
    )


def _extract_pipeline_result(log_response):
    """Extract the final structured Spark pipeline result."""
    return _extract_log_markers(
        log_response,
        "LAKEHOUSE_PIPELINE_RESULT=",
    )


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

        execution_started = time.monotonic()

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

            if state in ("success", "failed", "canceled"):
                duration_seconds = round(
                    time.monotonic() - execution_started,
                    3,
                )

                task_logs = None
                pipeline_result = None
                quality_report = None
                log_reference = (
                    f"/api/v2/dags/{DAG_ID}/dagRuns/{dag_run_id}"
                    f"/taskInstances/{TASK_ID}/logs/1"
                )

                try:
                    task_logs = client.get_task_logs(
                        DAG_ID,
                        dag_run_id,
                        TASK_ID,
                    )

                    pipeline_result = _extract_pipeline_result(task_logs)
                    quality_report = _extract_data_quality_report(task_logs)

                    if quality_report is None and pipeline_result:
                        quality_report = pipeline_result.get("data_quality_report")

                except Exception as log_error:
                    print(
                        "Warning: Could not retrieve Spark pipeline results: "
                        f"{log_error}"
                    )

                if state == "success":
                    if not pipeline_result:
                        return {
                            "status": "FAILED",
                            "message": (
                                "Airflow succeeded, but the structured "
                                "Spark pipeline result could not be retrieved."
                            ),
                            "run_id": run_id,
                            "dag_id": DAG_ID,
                            "dag_run_id": dag_run_id,
                            "airflow_state": state,
                            "duration_seconds": duration_seconds,
                            "execution_log_reference": log_reference,
                        }

                    actual_sha256 = pipeline_result.get("input_sha256")
                    input_integrity_verified = (
                        isinstance(actual_sha256, str)
                        and actual_sha256 == staging["sha256"]
                    )

                    if not input_integrity_verified:
                        return {
                            "status": "FAILED",
                            "message": (
                                "Spark completed, but input SHA-256 "
                                "verification could not be confirmed."
                            ),
                            "run_id": run_id,
                            "dag_id": DAG_ID,
                            "dag_run_id": dag_run_id,
                            "airflow_state": state,
                            "duration_seconds": duration_seconds,
                            "input_sha256": staging["sha256"],
                            "spark_input_sha256": actual_sha256,
                            "input_integrity_verified": False,
                            "execution_log_reference": log_reference,
                        }

                    snapshot_verification = pipeline_result.get(
                        "snapshot_verification",
                        {},
                    )
                    snapshot_verified = (
                        pipeline_result.get("snapshot_verified") is True
                        and isinstance(snapshot_verification, dict)
                        and all(
                            isinstance(snapshot_verification.get(layer), dict)
                            and snapshot_verification[layer].get("verified") is True
                            and snapshot_verification[layer].get("snapshot_id")
                            for layer in ("bronze", "silver", "gold")
                        )
                    )

                    if not snapshot_verified:
                        return {
                            "status": "FAILED",
                            "message": (
                                "Spark completed, but Iceberg snapshot verification "
                                "failed or could not be confirmed for all three layers."
                            ),
                            "run_id": run_id,
                            "dag_id": DAG_ID,
                            "dag_run_id": dag_run_id,
                            "airflow_state": state,
                            "duration_seconds": duration_seconds,
                            "input_sha256": staging["sha256"],
                            "input_integrity_verified": True,
                            "snapshot_verified": False,
                            "snapshot_verification": snapshot_verification,
                            "execution_log_reference": log_reference,
                        }

                    return {
                        "status": "SUCCESS",
                        "message": (
                            "Airflow and Spark pipeline completed successfully."
                        ),
                        "run_id": run_id,
                        "dag_id": DAG_ID,
                        "dag_run_id": dag_run_id,
                        "input_path": staging["hdfs_path"],
                        "input_sha256": staging["sha256"],
                        "airflow_state": state,
                        "bronze_path": pipeline_result.get("bronze_table"),
                        "silver_path": pipeline_result.get("silver_table"),
                        "gold_path": pipeline_result.get("gold_table"),
                        "data_quality_report": quality_report,
                        "duration_seconds": duration_seconds,
                        "input_integrity_verified": True,
                        "snapshot_verified": snapshot_verified,
                        "snapshot_verification": snapshot_verification,
                        "execution_log_reference": log_reference,
                    }

                return {
                    "status": "FAILED",
                    "message": (f"Airflow pipeline finished with state: {state}"),
                    "run_id": run_id,
                    "dag_id": DAG_ID,
                    "dag_run_id": dag_run_id,
                    "input_path": staging["hdfs_path"],
                    "airflow_state": state,
                    "data_quality_report": quality_report,
                    "duration_seconds": duration_seconds,
                    "execution_log_reference": log_reference,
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
