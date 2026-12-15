from langgraph.types import interrupt
from agent.state import AgentState


def build_execution_summary(state: AgentState) -> str:
    specification = state.get("pipeline_spec", {})
    layers = specification.get("layers", {})
    quality_result = state.get("quality", {})
    quality = quality_result.get("quality_report", quality_result)

    lines = ["ACTUAL PIPELINE TO BE EXECUTED"]

    # Pre-execution quality checks
    lines.append("\nPRE-EXECUTION QUALITY CHECK")
    lines.append(f"- Total rows: {quality.get('total_rows', 'Not available')}")
    lines.append(f"- Duplicate rows: {quality.get('duplicate_rows', 'Not available')}")
    lines.append(f"- Null counts: {quality.get('null_counts', 'Not available')}")
    lines.append(f"- Quality status: {quality.get('status', 'Not available')}")

    # Actual generated operations
    for layer_name in ["bronze", "silver", "gold"]:
        layer = layers.get(layer_name, {})
        operations = layer.get("operations", [])

        lines.append(f"\n{layer_name.upper()} OPERATIONS")

        for operation in operations:
            if isinstance(operation, str):
                lines.append(f"- {operation}")
            elif isinstance(operation, dict):
                name = operation.get("name", "Unknown operation")
                parameters = operation.get("parameters", {})
                lines.append(f"- {name}: {parameters}")

    lines.append("\nEXECUTION STATUS: NOT EXECUTED")
    lines.append("The pipeline will execute only after explicit approval.")

    return "\n".join(lines)


def approval_node(state: AgentState) -> dict:
    validation = state.get("pipeline_validation", {})

    if validation.get("status") != "PASSED":
        return {
            "approval": False,
            "error": "Execution blocked: pipeline validation did not pass.",
        }

    decision = interrupt(
        {
            "message": "Pipeline validated. Do you approve execution?",
            "pipeline_name": state.get("pipeline_spec", {}).get("pipeline_name"),
            "input_file": state.get("file_path"),
            "pipeline_plan": build_execution_summary(state),
            "pipeline_specification": state.get("pipeline_spec", {}),
            "validation_result": validation,
            "warning": "No pipeline execution has started. Approval is required.",
        }
    )

    return {"approval": decision}
