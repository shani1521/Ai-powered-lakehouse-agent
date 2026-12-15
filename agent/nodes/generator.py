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
        return profile.get("columns", {})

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

    # Split the request into individual requirement sentences.
    segments = [
        segment.strip() for segment in re.split(r"[\n.;]", request) if segment.strip()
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

    # 4. Categorical standardization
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
) -> dict:

    request = user_request.lower()
    columns = get_profile_columns(profile_data)
    available_columns = list(columns.keys())
    string_columns = get_string_columns(columns)

    # Identify grouping column.
    group_match = re.search(
        r"\b(?:group(?:ed)?\s+by|by)\s+([a-zA-Z_]+)",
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

    aggregations = {}

    # Identify requested average.
    for column in available_columns:
        escaped = re.escape(column.lower())

        if re.search(
            rf"\b(?:average|avg|mean)\s+{escaped}\b",
            request,
        ):
            aggregations[f"average_{column}"] = {
                "column": column,
                "function": "avg",
            }

    # Identify requested sum.
    for column in available_columns:
        escaped = re.escape(column.lower())

        if re.search(
            rf"\b(?:total|sum)\s+{escaped}\b",
            request,
        ):
            aggregations[f"total_{column}"] = {
                "column": column,
                "function": "sum",
            }

    # Identify requested minimum.
    for column in available_columns:
        escaped = re.escape(column.lower())

        if re.search(
            rf"\b(?:minimum|min)\s+{escaped}\b",
            request,
        ):
            aggregations[f"minimum_{column}"] = {
                "column": column,
                "function": "min",
            }

    # Identify requested maximum.
    for column in available_columns:
        escaped = re.escape(column.lower())

        if re.search(
            rf"\b(?:maximum|max)\s+{escaped}\b",
            request,
        ):
            aggregations[f"maximum_{column}"] = {
                "column": column,
                "function": "max",
            }

    # Identify count requests.
    count_requested = bool(
        re.search(
            r"\b(?:employee|customer|record|row)\s+count\b"
            r"|\bcount\s+of\s+(?:employees|customers|records|rows)\b"
            r"|\bnumber\s+of\s+(?:employees|customers|records|rows)\b",
            request,
        )
    )

    if count_requested:
        identifier_column = next(
            (
                column
                for column in available_columns
                if column.lower()
                in {
                    "employee_id",
                    "customer_id",
                    "id",
                }
            ),
            None,
        )

        count_column = identifier_column or available_columns[0]

        aggregations["total_records"] = {
            "column": count_column,
            "function": "count",
        }

    # Existing customer statistics functionality.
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

    # Do not silently generate an empty aggregation.
    if not aggregations:
        raise ValueError(
            "No supported aggregation metric could be identified "
            "from the user request."
        )

    return {
        "name": "aggregate_data",
        "parameters": {
            "group_by_columns": [group_column],
            "aggregations": aggregations,
        },
    }


def ensure_default_customer_statistics(
    specification: dict,
    user_request: str,
    profile_data: dict,
) -> dict:

    request = user_request.lower()

    if "customer statistics" not in request and "customer statistic" not in request:
        return specification

    gold = specification.setdefault("layers", {}).setdefault(
        "gold",
        {"operations": []},
    )

    gold["operations"] = [
        build_aggregation(user_request, profile_data),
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
    user_request = state.get("user_request", "")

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
                        build_aggregation(user_request, profile_data),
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
