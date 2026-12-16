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
        "bronze_table": execution.get("bronze_path"),
        "silver_table": execution.get("silver_path"),
        "gold_table": execution.get("gold_path"),
    }

    return {"final_report": report}
