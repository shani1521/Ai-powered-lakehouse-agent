from agent.state import AgentState


def reporting_node(state: AgentState) -> dict:
    """
    Convert the pipeline execution result into a structured final report.
    """

    execution = state.get("execution", {})

    if not isinstance(execution, dict):
        execution = {}

    status = execution.get("status", "UNKNOWN")

    messages = {
        "SUCCESS": "Pipeline executed successfully. All output layers were published.",
        "FAILED": "Pipeline execution failed. The previous successful manifest was preserved.",
        "BLOCKED": "Pipeline execution was blocked. No successful run was published.",
        "UNKNOWN": "Pipeline execution status is unavailable.",
    }

    report = {
        "status": status,
        "summary": messages.get(status, "Pipeline returned an unrecognized status."),
        "message": execution.get("message", "No execution message available."),
        "run_id": execution.get("run_id"),
        "bronze_path": execution.get("bronze_path"),
        "silver_path": execution.get("silver_path"),
        "gold_path": execution.get("gold_path"),
        "manifest_path": execution.get("manifest_path"),
    }

    return {"final_report": report}
