import json
import re

from agent.state import AgentState
from agent.tools.pipeline_validator import validate_pipeline_spec

# =========================================================
# JSON HELPERS (KEPT FOR BACKWARD COMPATIBILITY)
# =========================================================


def extract_json(response: str) -> dict:
    if not response or not response.strip():
        raise ValueError("Empty JSON response.")

    cleaned = response.strip()
    cleaned = re.sub(
        r"^```(?:json)?\s*",
        "",
        cleaned,
        flags=re.IGNORECASE,
    )
    cleaned = re.sub(r"\s*```$", "", cleaned)

    start = cleaned.find("{")

    if start == -1:
        raise ValueError("No JSON object found.")

    try:
        result, _ = json.JSONDecoder().raw_decode(cleaned[start:])
    except json.JSONDecodeError as error:
        raise ValueError(f"Invalid JSON: {error}") from error

    if not isinstance(result, dict):
        raise ValueError("Expected a JSON object.")

    return result


def repair_json_response(response: str) -> dict:
    # No LLM repair is needed in deterministic generation.
    # This helper remains for compatibility with existing imports.
    return extract_json(response)


# =========================================================
# PROFILE HELPERS
# =========================================================


def get_profile_columns(profile_data: dict) -> dict:
    if not isinstance(profile_data, dict):
        return {}

    if isinstance(profile_data.get("columns"), dict):
        return profile_data["columns"]

    profile = profile_data.get("profile", {})

    if isinstance(profile, dict):
        columns = profile.get("columns", {})
        return columns if isinstance(columns, dict) else {}

    return {}


def get_operation_name(operation):
    if isinstance(operation, str):
        return operation

    if isinstance(operation, dict):
        return operation.get("name")

    return None


def get_string_columns(columns: dict) -> list:
    result = []

    for column, details in columns.items():
        if not isinstance(details, dict):
            continue

        data_type = str(details.get("data_type", "")).lower()

        if data_type in {"string", "str"}:
            result.append(column)

    return result


def find_column_in_text(text: str, available_columns: list):
    text = text.lower()

    for column in sorted(available_columns, key=len, reverse=True):
        aliases = {column.lower()}

        if column.lower().endswith("y"):
            aliases.add(column.lower()[:-1] + "ies")
        elif column.lower().endswith("s"):
            aliases.add(column.lower()[:-1])
        else:
            aliases.add(column.lower() + "s")

        for alias in aliases:
            if re.search(rf"\b{re.escape(alias)}\b", text):
                return column

    return None


def get_numeric_type(data_type: str) -> bool:
    """Return whether a Spark/profile data type is numeric."""

    normalized_type = str(data_type).lower().strip()

    numeric_types = {
        "byte",
        "short",
        "smallint",
        "tinyint",
        "int",
        "integer",
        "bigint",
        "long",
        "float",
        "double",
        "decimal",
    }

    return normalized_type in numeric_types or normalized_type.startswith("decimal(")


# =========================================================
# SILVER REQUIREMENT GENERATION
# =========================================================


def enforce_explicit_requirements(
    specification: dict,
    user_request: str,
    profile_data: dict,
) -> dict:

    request = user_request.lower()
    columns = get_profile_columns(profile_data)
    available_columns = list(columns.keys())
    string_columns = get_string_columns(columns)

    layers = specification.setdefault("layers", {})
    silver_layer = layers.setdefault("silver", {})
    silver = silver_layer.setdefault("operations", [])

    def has_operation(name):
        return any(get_operation_name(operation) == name for operation in silver)

    def insert_before_writer(operation):
        index = next(
            (
                i
                for i, existing in enumerate(silver)
                if get_operation_name(existing) == "write_silver"
            ),
            len(silver),
        )
        silver.insert(index, operation)

    # Split the request into individual lowercase sentences.
    # This ensures phrase detection is case-insensitive.
    segments = [
        segment.strip().lower()
        for segment in re.split(r"[\n.;]", request)
        if segment.strip()
    ]

    # 1. Duplicate removal
    duplicate_phrases = [
        "remove duplicate",
        "drop duplicate",
        "duplicate removal",
        "deduplicate",
        "deduplication",
    ]

    duplicate_requested = any(
        phrase in segment for segment in segments for phrase in duplicate_phrases
    )

    if duplicate_requested and not has_operation("remove_duplicates"):
        insert_before_writer(
            {
                "name": "remove_duplicates",
            }
        )

    # 2. Missing-value removal
    removal_phrases = [
        "remove rows with missing",
        "remove records with missing",
        "drop rows with missing",
        "drop records with missing",
        "remove rows with null",
        "drop rows with null",
        "remove missing values",
        "remove null values",
        "remove missing data",
        "drop missing values",
        "remove nulls",
        "drop nulls",
    ]

    removal_segments = [
        segment
        for segment in segments
        if any(phrase in segment for phrase in removal_phrases)
    ]

    if removal_segments and not has_operation("remove_nulls"):
        target_columns = set()

        for segment in removal_segments:
            for column in available_columns:
                aliases = {
                    column.lower(),
                    column.lower() + "s",
                }

                if column.lower().endswith("y"):
                    aliases.add(column.lower()[:-1] + "ies")

                if any(
                    re.search(
                        rf"\b{re.escape(alias)}\b",
                        segment,
                    )
                    for alias in aliases
                ):
                    target_columns.add(column)

        if target_columns:
            insert_before_writer(
                {
                    "name": "remove_nulls",
                    "parameters": {
                        "columns": sorted(target_columns),
                    },
                }
            )

    # 3. String trimming
    trim_phrases = [
        "trim whitespace",
        "trim strings",
        "trim string",
        "remove whitespace",
        "remove leading and trailing spaces",
    ]

    trim_requested = any(
        phrase in segment for segment in segments for phrase in trim_phrases
    )

    if trim_requested and not has_operation("trim_string_columns"):
        insert_before_writer(
            {
                "name": "trim_string_columns",
            }
        )

    # 4. Numeric age validation
    age_range_phrases = [
        "validate age",
        "valid age range",
        "remove invalid age",
        "filter invalid age",
        "exclude invalid age",
        "age between 0 and 120",
        "age from 0 to 120",
        "age range 0 to 120",
        "ages between 0 and 120",
    ]

    age_validation_requested = any(
        phrase in segment for segment in segments for phrase in age_range_phrases
    )

    # Find the age column without depending on capitalization.
    age_column = next(
        (column for column in available_columns if column.lower() == "age"),
        None,
    )

    if age_validation_requested and age_column:
        age_details = columns[age_column]

        if isinstance(age_details, dict):
            age_type = age_details.get("data_type", "")

            if get_numeric_type(age_type):
                already_added = any(
                    isinstance(operation, dict)
                    and operation.get("name") == "validate_numeric_range"
                    and operation.get("parameters", {}).get("column") == age_column
                    for operation in silver
                )

                if not already_added:
                    insert_before_writer(
                        {
                            "name": "validate_numeric_range",
                            "parameters": {
                                "column": age_column,
                                "minimum": 0,
                                "maximum": 120,
                            },
                        }
                    )

    # 5. Categorical standardization
    standardization_phrases = [
        "standardize",
        "standardise",
        "standardization",
        "standardisation",
    ]

    standardization_segments = [
        segment
        for segment in segments
        if any(phrase in segment for phrase in standardization_phrases)
    ]

    for segment in standardization_segments:
        target_column = find_column_in_text(
            segment,
            string_columns,
        )

        if target_column:
            already_added = any(
                isinstance(operation, dict)
                and operation.get("name") == "standardize_categorical_column"
                and operation.get("parameters", {}).get("column") == target_column
                for operation in silver
            )

            if not already_added:
                insert_before_writer(
                    {
                        "name": "standardize_categorical_column",
                        "parameters": {
                            "column": target_column,
                        },
                    }
                )

    return specification


# =========================================================
# GOLD AGGREGATION GENERATION
# =========================================================


def build_aggregation(
    user_request: str,
    profile_data: dict,
    interpreted_intent: dict = None,
) -> dict:
    request = user_request.lower()
    columns = get_profile_columns(profile_data)
    available_columns = list(columns.keys())
    string_columns = get_string_columns(columns)

    aggregations = {}
    group_columns = []

    # Use validated structured intent when available.
    if isinstance(interpreted_intent, dict):
        requirements = interpreted_intent.get("requirements", [])

        for requirement in requirements:
            if not isinstance(requirement, dict):
                continue

            if requirement.get("layer") != "gold":
                continue

            function = requirement.get("function")
            if function not in {"count", "sum", "avg", "min", "max"}:
                continue

            requested_columns = requirement.get("columns", [])
            requested_groups = requirement.get("group_by_columns", [])
            operation = requirement.get("operation", "").lower()

            if not isinstance(requested_columns, list):
                continue

            if not isinstance(requested_groups, list):
                continue

            # Resolve grouping columns against the actual dataset schema.
            valid_groups = [
                column
                for column in requested_groups
                if isinstance(column, str) and column in columns
            ]

            # Recover grouping information from an explicit
            # operation name such as customer_statistics_by_country.
            if not valid_groups and "_by_" in operation:
                suffix = operation.rsplit("_by_", 1)[1]
                matching_column = next(
                    (
                        column
                        for column in available_columns
                        if column.lower() == suffix.lower()
                    ),
                    None,
                )
                if matching_column:
                    valid_groups.append(matching_column)

            # Qwen may identify the grouping column in "columns"
            # rather than "group_by_columns".
            if not valid_groups and "by_" in operation:
                valid_groups = [
                    column
                    for column in requested_columns
                    if isinstance(column, str)
                    and column in columns
                    and column in string_columns
                ]

            if valid_groups:
                group_columns = valid_groups

            metric_columns = [
                column
                for column in requested_columns
                if isinstance(column, str)
                and column in columns
                and column not in group_columns
            ]

            # Count uses a stable identifier when one is available.
            if function == "count":
                count_column = next(
                    (
                        column
                        for column in available_columns
                        if column.lower() in {"customer_id", "employee_id", "id"}
                    ),
                    available_columns[0] if available_columns else None,
                )

                if count_column:
                    aggregations["total_records"] = {
                        "column": count_column,
                        "function": "count",
                    }

            else:
                for column in metric_columns:
                    prefixes = {
                        "avg": "average",
                        "sum": "total",
                        "min": "minimum",
                        "max": "maximum",
                    }

                    aggregations[f"{prefixes[function]}_{column}"] = {
                        "column": column,
                        "function": function,
                    }

    # Fall back to the existing deterministic natural-language rules.
    if not aggregations:
        group_match = re.search(
            r"\b(?:group(?:ed)?\s+by|by|per|for\s+each|in\s+each)\s+([a-zA-Z_]+)",
            request,
        )

        group_column = None

        if group_match:
            group_column = find_column_in_text(
                group_match.group(1),
                available_columns,
            )

        if not group_column and string_columns:
            group_column = string_columns[0]

        if not group_column:
            raise ValueError(
                "Cannot determine a valid grouping column for Gold aggregation."
            )

        group_columns = [group_column]

        aggregation_patterns = {
            "avg": r"\b(?:average|avg|mean)\b",
            "sum": r"\b(?:sum|total)\b",
            "min": r"\b(?:minimum|min)\b",
            "max": r"\b(?:maximum|max)\b",
        }

        for column in available_columns:
            column_words = column.lower().replace("_", " ")
            words = column_words.split()

            column_variants = {column_words}

            if words:
                plural_words = words.copy()
                if not plural_words[-1].endswith("s"):
                    plural_words[-1] += "s"
                column_variants.add(" ".join(plural_words))

            column_pattern = "|".join(
                re.escape(value)
                for value in sorted(
                    column_variants,
                    key=len,
                    reverse=True,
                )
            )

            for function_name, metric_pattern in aggregation_patterns.items():
                pattern = (
                    metric_pattern
                    + r"\s+(?:of\s+)?"
                    + r"(?:(?:customer|employee|record|row)\s+)?"
                    + rf"(?:{column_pattern})\b"
                )

                if re.search(pattern, request):
                    prefixes = {
                        "avg": "average",
                        "sum": "total",
                        "min": "minimum",
                        "max": "maximum",
                    }

                    aggregations[f"{prefixes[function_name]}_{column}"] = {
                        "column": column,
                        "function": function_name,
                    }

            if column.lower() == "age":
                if re.search(r"\b(?:oldest|eldest)\b", request):
                    aggregations["maximum_age"] = {
                        "column": column,
                        "function": "max",
                    }

                if re.search(r"\byoungest\b", request):
                    aggregations["minimum_age"] = {
                        "column": column,
                        "function": "min",
                    }

        count_requested = bool(
            re.search(
                r"\b(?:employee|employees|customer|customers|"
                r"record|records|row|rows)\s+count\b"
                r"|\bcount\s+of\s+(?:employees|customers|records|rows)\b"
                r"|\bnumber\s+of\s+(?:employees|customers|records|rows)\b"
                r"|\bcount\s+(?:employees|customers|records|rows)\b",
                request,
            )
        )

        if count_requested:
            count_column = next(
                (
                    column
                    for column in available_columns
                    if column.lower() in {"employee_id", "customer_id", "id"}
                ),
                available_columns[0],
            )

            aggregations["total_records"] = {
                "column": count_column,
                "function": "count",
            }

        if "customer statistics" in request or "customer statistic" in request:
            for output_name, column, function in [
                ("total_customers", "customer_id", "count"),
                ("total_age", "age", "sum"),
                ("average_age", "age", "avg"),
                ("minimum_age", "age", "min"),
                ("maximum_age", "age", "max"),
            ]:
                if column in available_columns:
                    aggregations[output_name] = {
                        "column": column,
                        "function": function,
                    }

    if not aggregations:
        raise ValueError(
            "No supported aggregation metric could be identified "
            "from the user request."
        )

    if not group_columns:
        raise ValueError(
            "Cannot determine a valid grouping column for Gold aggregation."
        )

    return {
        "name": "aggregate_data",
        "parameters": {
            "group_by_columns": group_columns,
            "aggregations": aggregations,
        },
    }


def ensure_default_customer_statistics(
    specification: dict,
    user_request: str,
    profile_data: dict,
    interpreted_intent: dict = None,
) -> dict:

    request = user_request.lower()

    if "customer statistics" not in request and "customer statistic" not in request:
        return specification

    gold = specification.setdefault("layers", {}).setdefault(
        "gold",
        {"operations": []},
    )

    gold["operations"] = [
        build_aggregation(
            user_request,
            profile_data,
            interpreted_intent,
        ),
        "write_gold",
    ]

    return specification


# =========================================================
# OPERATION NORMALIZATION
# =========================================================


def normalize_operations(
    specification: dict,
    user_request: str,
    profile_data: dict,
) -> dict:

    # Executable operations are constructed by Python.
    # This function is retained for compatibility.
    return specification


# =========================================================
# DETERMINISTIC PIPELINE GENERATOR
# =========================================================


def generator_node(state: AgentState) -> dict:

    inspection = state.get("inspection", {})
    profiling = state.get("profiling", {})

    file_name = inspection.get("file_name", "")

    source_format = inspection.get("file_format") or inspection.get("format") or ""

    source_format = source_format.lower()

    profile_data = profiling.get("profile", profiling)
    # Always use the original request for deterministic requirement enforcement.
    user_request = state.get("user_request") or state.get(
        "generation_request",
        "",
    )

    if not file_name:
        return {
            "pipeline_spec": {},
            "error": "Dataset filename is missing.",
        }

    if source_format not in {"csv", "json", "parquet"}:
        return {
            "pipeline_spec": {},
            "error": f"Unsupported source format: {source_format}",
        }

    columns = get_profile_columns(profile_data)

    if not columns:
        return {
            "pipeline_spec": {},
            "error": "Dataset profile contains no columns.",
        }

    try:
        reader_operation = f"read_{source_format}"

        specification = {
            "pipeline_name": (f"{file_name.rsplit('.', 1)[0]}_pipeline"),
            "input_file": file_name,
            "source_format": source_format,
            "layers": {
                "bronze": {
                    "operations": [
                        reader_operation,
                        "write_bronze",
                    ],
                },
                "silver": {
                    "operations": [
                        "write_silver",
                    ],
                },
                "gold": {
                    "operations": [
                        build_aggregation(
                            user_request,
                            profile_data,
                            state.get("interpreted_intent"),
                        ),
                        "write_gold",
                    ],
                },
            },
            "design_notes": (
                "Pipeline specification generated deterministically "
                "from the user requirements and inspected dataset schema."
            ),
        }

        # Enforce Silver requirements.
        specification = enforce_explicit_requirements(
            specification,
            user_request,
            profile_data,
        )

        # Preserve the customer statistics behaviour.
        specification = ensure_default_customer_statistics(
            specification,
            user_request,
            profile_data,
            state.get("interpreted_intent"),
        )

        # Validate before returning.
        validation = validate_pipeline_spec(specification)

        if validation.get("status") != "PASSED":
            return {
                "pipeline_spec": specification,
                "pipeline_validation": validation,
                "error": (
                    "Generated pipeline failed validation: "
                    + "; ".join(validation.get("errors", []))
                ),
            }

        print("\n========== DETERMINISTIC PIPELINE GENERATED ==========")
        print(json.dumps(specification, indent=2))

        return {
            "pipeline_spec": specification,
            "pipeline_validation": validation,
        }

    except Exception as error:
        return {
            "pipeline_spec": {},
            "error": f"Pipeline generation failed: {error}",
        }
