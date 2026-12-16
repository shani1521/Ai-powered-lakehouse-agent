import re

from agent.state import AgentState
from agent.tools.pipeline_validator import validate_pipeline_spec


def get_operation_names(operations):
    names = []

    for operation in operations:
        if isinstance(operation, str):
            names.append(operation)
        elif isinstance(operation, dict):
            name = operation.get("name")
            if isinstance(name, str):
                names.append(name)

    return names


def get_column_aliases(column):
    column = column.lower()
    aliases = {column}

    if column.endswith("y"):
        aliases.add(column[:-1] + "ies")
    else:
        aliases.add(column + "s")

    return aliases


def find_columns_in_text(text, available_columns):
    found = set()
    text = text.lower()

    for column in available_columns:
        for alias in get_column_aliases(column):
            if re.search(rf"\b{re.escape(alias)}\b", text):
                found.add(column)

    return found


def find_exact_columns_in_text(text, available_columns):
    """
    Match dataset columns and their plural forms.

    Avoid interpreting 'department names' as a reference
    to a separate dataset column called 'name'.
    """
    found = set()
    text = text.lower()

    for column in available_columns:
        aliases = get_column_aliases(column)

        for alias in aliases:
            if column.lower() == "name" and alias == "names":
                other_columns = set(available_columns) - {"name"}

                preceded_by_another_column = any(
                    re.search(
                        rf"\b{re.escape(other_column.lower())}\s+names\b",
                        text,
                    )
                    for other_column in other_columns
                )

                if preceded_by_another_column:
                    continue

            if re.search(rf"\b{re.escape(alias.lower())}\b", text):
                found.add(column)

    return found


def resolve_column_name(requested_column, available_columns):
    """
    Resolve a requested column name against the dataset schema,
    including simple singular/plural variations.
    """
    requested_column = requested_column.lower()

    if requested_column in available_columns:
        return available_columns[requested_column]

    for column in available_columns.values():
        if requested_column in get_column_aliases(column):
            return column

    return None


def check_requirement_coverage(user_request, specification, state):
    errors = []

    request = user_request.lower()

    layers = specification.get("layers", {})

    silver_operations = layers.get("silver", {}).get("operations", [])
    gold_operations = layers.get("gold", {}).get("operations", [])

    silver_names = get_operation_names(silver_operations)

    profiling = state.get("profiling", {})
    profile = profiling.get("profile", profiling)

    columns = profile.get("columns", {})

    available_columns = {column.lower(): column for column in columns}

    # --------------------------------------------------
    # 1. Duplicate removal
    # --------------------------------------------------

    duplicate_requested = any(
        phrase in request
        for phrase in [
            "remove duplicates",
            "remove duplicate",
            "drop duplicates",
            "duplicate removal",
            "deduplicate",
            "deduplication",
        ]
    )

    if duplicate_requested and "remove_duplicates" not in silver_names:
        errors.append(
            "Duplicate removal was requested, but "
            "remove_duplicates is missing from Silver."
        )

    # --------------------------------------------------
    # 2. Missing-value checks versus removal
    # --------------------------------------------------

    missing_check_requested = any(
        phrase in request
        for phrase in [
            "missing value check",
            "missing values check",
            "check missing values",
            "check for missing values",
            "null check",
            "null checks",
            "check null values",
            "check for null values",
        ]
    )

    missing_removal_requested = any(
        phrase in request
        for phrase in [
            "remove missing values",
            "remove missing records",
            "remove rows with missing",
            "drop rows with missing",
            "remove records with missing",
            "drop missing values",
            "remove nulls",
            "drop nulls",
            "filter out nulls",
            "filter rows with null",
        ]
    )

    quality = state.get("quality", {})
    quality_report = quality.get("quality_report", quality)

    if missing_check_requested:
        null_counts = quality_report.get("null_counts")

        if not isinstance(null_counts, dict):
            errors.append(
                "Missing-value checks were requested, "
                "but no valid null-count report is available."
            )

    if missing_removal_requested:
        null_operation = next(
            (
                operation
                for operation in silver_operations
                if isinstance(operation, dict)
                and operation.get("name") == "remove_nulls"
            ),
            None,
        )

        if null_operation is None:
            errors.append(
                "Missing-value removal was requested, "
                "but remove_nulls is missing from Silver."
            )
        else:
            parameters = null_operation.get("parameters", {})

            configured_columns = set(parameters.get("columns", []))

            segments = re.split(r"[\n.;]", request)

            requested_columns = set()

            for segment in segments:
                if any(
                    phrase in segment
                    for phrase in [
                        "remove missing",
                        "remove rows with missing",
                        "drop rows with missing",
                        "remove records with missing",
                        "drop missing",
                        "remove null",
                        "drop null",
                        "filter out null",
                        "filter rows with null",
                    ]
                ):
                    requested_columns.update(
                        find_columns_in_text(
                            segment,
                            available_columns,
                        )
                    )

            if requested_columns and not requested_columns.issubset(configured_columns):
                errors.append("remove_nulls does not cover all requested columns.")

    # --------------------------------------------------
    # 3. String trimming
    # --------------------------------------------------

    trim_requested = any(
        phrase in request
        for phrase in [
            "trim ",
            "trim names",
            "trim strings",
            "remove whitespace",
            "remove leading and trailing spaces",
        ]
    )

    if trim_requested and "trim_string_columns" not in silver_names:
        errors.append(
            "String trimming was requested, but "
            "trim_string_columns is missing from Silver."
        )

    # --------------------------------------------------
    # 4. Categorical standardization
    # --------------------------------------------------

    standardization_requested = any(
        phrase in request
        for phrase in [
            "standardize",
            "standardise",
            "standardization",
            "standardisation",
        ]
    )

    if standardization_requested:
        standardization_operations = [
            operation
            for operation in silver_operations
            if isinstance(operation, dict)
            and operation.get("name") == "standardize_categorical_column"
        ]

        configured_columns = {
            operation.get("parameters", {}).get("column", "").lower()
            for operation in standardization_operations
        }

        segments = re.split(r"[\n.;]", request)

        requested_columns = set()

        for segment in segments:
            if any(
                word in segment
                for word in [
                    "standardize",
                    "standardise",
                    "standardization",
                    "standardisation",
                ]
            ):
                requested_columns.update(
                    find_exact_columns_in_text(
                        segment,
                        available_columns,
                    )
                )

        if not requested_columns:
            errors.append(
                "Standardization was requested, but its target "
                "dataset column could not be identified."
            )

        for column in requested_columns:
            if column.lower() not in configured_columns:
                errors.append(
                    f"Standardization of '{column}' was requested, "
                    "but it is missing from Silver."
                )

    # --------------------------------------------------
    # 5. Aggregation and grouping
    # --------------------------------------------------

    aggregation_requested = any(
        phrase in request
        for phrase in [
            "statistics",
            "statistic",
            "aggregate",
            "aggregation",
            "summarize",
            "summary",
            "group by",
            "grouped by",
            "average",
            "avg",
            "mean",
            "sum",
            "total",
            "minimum",
            "maximum",
            "min",
            "max",
            "oldest",
            "eldest",
            "youngest",
            "count",
        ]
    )

    if aggregation_requested:
        aggregate_operations = [
            operation
            for operation in gold_operations
            if isinstance(operation, dict) and operation.get("name") == "aggregate_data"
        ]

        if not aggregate_operations:
            errors.append(
                "Statistics or aggregation were requested, "
                "but aggregate_data is missing from Gold."
            )

        else:
            parameters = aggregate_operations[0].get("parameters", {})

            group_columns = parameters.get("group_by_columns", [])
            aggregations = parameters.get("aggregations", {})

            # Check requested grouping columns.
            grouping_matches = re.findall(
                r"\b(?:group(?:ed)?\s+by|by|per|for\s+each|in\s+each)"
                r"\s+([a-zA-Z_]+)",
                request,
            )

            for requested_column in grouping_matches:
                actual_column = resolve_column_name(
                    requested_column,
                    available_columns,
                )

                if actual_column is None:
                    errors.append(
                        f"Requested grouping column '{requested_column}' "
                        "does not exist in the dataset."
                    )

                elif actual_column not in group_columns:
                    errors.append(
                        f"Gold aggregation is missing requested "
                        f"grouping column '{actual_column}'."
                    )

            # Identify configured metrics.
            configured_metrics = {
                (
                    config.get("function"),
                    config.get("column", "").lower(),
                )
                for config in aggregations.values()
                if isinstance(config, dict)
            }

            # Check average, sum, minimum and maximum requests.
            metric_patterns = {
                "avg": (
                    r"\b(?:average|avg|mean)\s+"
                    r"(?:of\s+)?"
                    r"(?:(?:customer|employee|record|row)\s+)?"
                    r"([a-zA-Z_]+)"
                ),
                "sum": (
                    r"\b(?:sum|total)\s+"
                    r"(?!number\b)"
                    r"(?:of\s+)?"
                    r"(?:(?:customer|employee|record|row)\s+)?"
                    r"([a-zA-Z_]+)"
                ),
                "min": (
                    r"\b(?:minimum|min)\s+"
                    r"(?:of\s+)?"
                    r"(?:(?:customer|employee|record|row)\s+)?"
                    r"([a-zA-Z_]+)"
                ),
                "max": (
                    r"\b(?:maximum|max)\s+"
                    r"(?:of\s+)?"
                    r"(?:(?:customer|employee|record|row)\s+)?"
                    r"([a-zA-Z_]+)"
                ),
            }

            for function, pattern in metric_patterns.items():
                matches = re.findall(pattern, request)

                for requested_metric in matches:
                    actual_column = resolve_column_name(
                        requested_metric,
                        available_columns,
                    )

                    if actual_column is None:
                        errors.append(
                            f"Requested aggregation column "
                            f"'{requested_metric}' does not exist."
                        )

                    elif (
                        function,
                        actual_column.lower(),
                    ) not in configured_metrics:
                        errors.append(
                            f"Gold is missing the requested "
                            f"{function} aggregation on '{actual_column}'."
                        )

            # Interpret oldest/eldest as maximum age.
            oldest_requested = bool(
                re.search(
                    r"\b(?:oldest|eldest)\s+"
                    r"(?:customer|customers|employee|employees|"
                    r"person|people|individual|individuals|age)\b",
                    request,
                )
            )

            if oldest_requested:
                if "age" not in available_columns:
                    errors.append(
                        "Oldest-person analysis was requested, "
                        "but no age column exists."
                    )
                elif ("max", "age") not in configured_metrics:
                    errors.append(
                        "Oldest-person analysis was requested, "
                        "but Gold is missing maximum age."
                    )

            # Interpret youngest as minimum age.
            youngest_requested = bool(
                re.search(
                    r"\byoungest\s+"
                    r"(?:customer|customers|employee|employees|"
                    r"person|people|individual|individuals|age)\b",
                    request,
                )
            )

            if youngest_requested:
                if "age" not in available_columns:
                    errors.append(
                        "Youngest-person analysis was requested, "
                        "but no age column exists."
                    )
                elif ("min", "age") not in configured_metrics:
                    errors.append(
                        "Youngest-person analysis was requested, "
                        "but Gold is missing minimum age."
                    )

            # Check requested record counts.
            count_requested = bool(
                re.search(
                    r"\bcount\b" r"|\bnumber\s+of\b" r"|\btotal\s+number\s+of\b",
                    request,
                )
            )

            if count_requested:
                has_count = any(
                    function == "count" for function, column in configured_metrics
                )

                if not has_count:
                    errors.append(
                        "Employee/customer/record count was requested, "
                        "but Gold has no count aggregation."
                    )

    return errors


def validation_node(state: AgentState) -> dict:
    specification = state.get("pipeline_spec", {})

    # First: technical validation.
    technical_result = validate_pipeline_spec(specification)

    if technical_result.get("status") != "PASSED":
        return {
            "pipeline_validation": {
                **technical_result,
                "technical_status": "FAILED",
                "requirement_status": "NOT_CHECKED",
            },
            "error": "Pipeline technical validation failed.",
        }

    # Second: requirement validation.
    requirement_errors = check_requirement_coverage(
        user_request=state.get("user_request", ""),
        specification=specification,
        state=state,
    )

    if requirement_errors:
        return {
            "pipeline_validation": {
                "status": "FAILED",
                "technical_status": "PASSED",
                "requirement_status": "FAILED",
                "errors": requirement_errors,
                "message": (
                    "Pipeline is technically valid but does not "
                    "satisfy all recognizable user requirements."
                ),
            },
            "error": "Pipeline requirement validation failed.",
        }

    return {
        "pipeline_validation": {
            "status": "PASSED",
            "technical_status": "PASSED",
            "requirement_status": "PASSED",
            "errors": [],
            "message": (
                "Pipeline passed technical validation and "
                "recognizable requirement checks."
            ),
        }
    }
