from agent.tools.pipeline_executor import run_generated_pipeline
from agent.tools.pipeline_validator import validate_pipeline_spec


def execute_pipeline(
    input_path: str,
    specification: dict | None = None,
    approved: bool = False,
    inspected_path: str | None = None,
    inspected_sha256: str | None = None,
) -> dict:
    """
    Execute a generated pipeline only after explicit approval,
    successful validation, path verification, and content verification.
    """

    # Approval is always checked first.
    if approved is not True:
        return {
            "status": "BLOCKED",
            "message": "Pipeline execution requires explicit approval.",
        }

    if not inspected_path:
        return {
            "status": "BLOCKED",
            "message": "Execution requires the previously inspected input path.",
        }

    if not inspected_sha256:
        return {
            "status": "BLOCKED",
            "message": "Execution requires the original inspection SHA-256 fingerprint.",
        }

    validation = validate_pipeline_spec(specification)

    if validation.get("status") != "PASSED":
        return {
            "status": "BLOCKED",
            "message": "Pipeline specification failed validation.",
            "validation": validation,
        }

    return run_generated_pipeline(
        input_path=input_path,
        specification=specification,
        inspected_path=inspected_path,
        inspected_sha256=inspected_sha256,
        approved=True,
    )
