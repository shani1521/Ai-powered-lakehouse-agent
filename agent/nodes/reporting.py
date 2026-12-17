from agent.state import AgentState


def reporting_node(state: AgentState) -> dict:
    execution = state.get("execution", {})

    if not isinstance(execution, dict):
        execution = {}

    status = execution.get("status", "UNKNOWN")

    messages = {
        "SUCCESS": (
            "Pipeline executed successfully. "
            "Bronze, Silver and Gold Iceberg tables are available."
        ),
        "FAILED": (
            "Pipeline execution failed. "
            "Check the Airflow run and task logs for details."
        ),
        "BLOCKED": (
            "Pipeline execution was blocked. " "No production pipeline was launched."
        ),
        "UNKNOWN": "Pipeline execution status is unavailable.",
    }

    bronze_path = execution.get("bronze_path")
    silver_path = execution.get("silver_path")
    gold_path = execution.get("gold_path")

    report = {
        "status": status,
        "summary": messages.get(
            status,
            "Pipeline execution status is unavailable.",
        ),
        "message": execution.get(
            "message",
            "No execution message available.",
        ),
        "run_id": execution.get("run_id"),
        "dag_id": execution.get("dag_id"),
        "dag_run_id": execution.get("dag_run_id"),
        "airflow_state": execution.get("airflow_state"),
        "input_path": execution.get("input_path"),
        "input_sha256": execution.get("input_sha256"),
        "input_integrity_verified": execution.get("input_integrity_verified"),
        "bronze_path": bronze_path,
        "silver_path": silver_path,
        "gold_path": gold_path,
        "bronze_table": execution.get("bronze_table", bronze_path),
        "silver_table": execution.get("silver_table", silver_path),
        "gold_table": execution.get("gold_table", gold_path),
        "execution_log_path": execution.get("execution_log_path"),
        "execution_log_reference": execution.get("execution_log_reference"),
        "duration_seconds": execution.get("duration_seconds"),
        "snapshot_verified": execution.get("snapshot_verified"),
        "snapshot_verification": execution.get("snapshot_verification"),
        "data_quality_report": execution.get("data_quality_report"),
    }

    return {"final_report": report}
