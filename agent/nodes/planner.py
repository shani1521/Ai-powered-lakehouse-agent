from agent.state import AgentState


def describe_operation(operation) -> str:
    """Convert a pipeline operation into a readable description."""

    if isinstance(operation, str):
        descriptions = {
            "read_csv": "Read the input dataset from CSV format.",
            "write_bronze": "Save the ingested raw dataset to the Bronze layer.",
            "write_silver": "Save the transformed dataset to the Silver layer.",
            "write_gold": "Save the aggregated dataset to the Gold layer.",
        }
        return descriptions.get(operation, f"Execute operation: {operation}")

    if not isinstance(operation, dict):
        return f"Unknown operation: {operation}"

    name = operation.get("name", "Unknown operation")
    parameters = operation.get("parameters", {})

    if name == "remove_duplicates":
        return "Remove completely duplicated rows."

    if name == "remove_nulls":
        columns = parameters.get("columns", [])
        return f"Remove rows containing null values in: {', '.join(columns)}."

    if name == "trim_string_columns":
        return "Trim leading and trailing whitespace from string columns."

    if name == "standardize_categorical_column":
        column = parameters.get("column", "unspecified")
        return (
            f"Standardize capitalization and trim whitespace "
            f"in the '{column}' column."
        )

    if name == "validate_numeric_range":
        column = parameters.get("column", "unspecified")
        minimum = parameters.get("minimum", "unspecified")
        maximum = parameters.get("maximum", "unspecified")
        return (
            f"Keep rows where '{column}' is between "
            f"{minimum} and {maximum}."
        )

    if name == "aggregate_data":
        groups = parameters.get("group_by_columns", [])
        aggregations = parameters.get("aggregations", {})

        descriptions = [
            f"Group records by: {', '.join(groups)}."
        ]

        for output_name, config in aggregations.items():
            function = config.get("function", "unknown")
            column = config.get("column", "unknown")

            function_descriptions = {
                "count": "Count",
                "sum": "Calculate the total of",
                "avg": "Calculate the average of",
                "min": "Find the minimum of",
                "max": "Find the maximum of",
            }

            action = function_descriptions.get(
                function,
                f"Apply {function} to",
            )

            descriptions.append(
                f"{action} '{column}' -> '{output_name}'."
            )

        return " ".join(descriptions)

    return f"Execute operation '{name}' with parameters: {parameters}"


def planner_node(state: AgentState) -> dict:
    """
    Build a factual pipeline report from inspection,
    profiling, quality results, and the actual specification.
    """

    inspection = state.get("inspection", {})
    profiling = state.get("profiling", {})
    quality = state.get("quality", {})
    specification = state.get("pipeline_spec", {})

    if not specification:
        return {
            "plan": "",
            "error": "Pipeline specification is missing.",
        }

    if inspection.get("status") != "SUCCESS":
        return {
            "plan": "",
            "error": "Dataset inspection was unsuccessful.",
        }

    profile = profiling.get("profile", {})
    quality_report = quality.get("quality_report", {})

    if profiling.get("status") != "SUCCESS" or not profile:
        return {
            "plan": "",
            "error": "Dataset profiling results are missing or unsuccessful.",
        }

    if quality.get("status") != "SUCCESS" or not quality_report:
        return {
            "plan": "",
            "error": "Dataset quality results are missing or unsuccessful.",
        }

    layers = specification.get("layers", {})

    if not isinstance(layers, dict):
        return {
            "plan": "",
            "error": "Pipeline layers are invalid.",
        }

    lines = []

    # 1. Dataset summary
    lines.extend([
        "DATASET SUMMARY",
        f"File: {inspection.get('file_name', 'Unknown')}",
        f"Format: {inspection.get('file_format', 'Unknown')}",
        f"Rows: {profile.get('row_count', 'Unknown')}",
        f"Columns: {profile.get('column_count', 'Unknown')}",
        "",
        "COLUMN DETAILS",
    ])

    for column, details in profile.get("columns", {}).items():
        lines.append(
            f"- {column}: {details.get('data_type', 'Unknown')}"
        )

    # 2. Data quality
    lines.extend([
        "",
        "DATA QUALITY",
        f"Total rows: {quality_report.get('total_rows', 'Unknown')}",
        f"Duplicate rows: {quality_report.get('duplicate_rows', 'Unknown')}",
        "Null counts:",
    ])

    for column, count in quality_report.get("null_counts", {}).items():
        lines.append(f"- {column}: {count}")

    lines.extend([
        f"Quality status: {quality_report.get('status', 'Unknown')}",
        (
            "These are pre-execution quality checks. "
            "They do not mean the pipeline has cleaned the data."
        ),
    ])

    # 3. User requirements
    lines.extend([
        "",
        "USER REQUIREMENTS",
        state.get("user_request", "No request provided."),
    ])

    # 4. Actual medallion pipeline
    lines.extend([
        "",
        "ACTUAL MEDALLION PIPELINE",
    ])

    for layer_name in ("bronze", "silver", "gold"):
        layer = layers.get(layer_name, {})
        operations = layer.get("operations", [])

        lines.extend([
            "",
            f"{layer_name.upper()} OPERATIONS",
        ])

        for operation in operations:
            lines.append(f"- {describe_operation(operation)}")

    # 5. Missing information
    lines.extend([
        "",
        "MISSING INFORMATION",
        (
            "No missing information detected in the available "
            "inspection and profiling results."
        ),
    ])

    # 6. Execution status
    lines.extend([
        "",
        "EXECUTION STATUS",
        "NOT EXECUTED",
        "The pipeline requires explicit approval before execution.",
    ])

    return {
        "plan": "\n".join(lines)
    }
