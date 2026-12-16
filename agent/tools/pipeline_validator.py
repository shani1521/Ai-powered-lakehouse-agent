from agent.tools.operation_registry import get_allowed_operations

READ_OPERATIONS = {
    "csv": "read_csv",
    "json": "read_json",
    "parquet": "read_parquet",
}

GENERIC_SILVER_OPERATIONS = {
    "remove_duplicates",
    "remove_nulls",
    "trim_string_columns",
    "standardize_categorical_column",
    "validate_numeric_range",
}

SUPPORTED_AGGREGATIONS = {"count", "sum", "avg", "min", "max"}


def validate_data_quality_config(config):
    if not isinstance(config, dict):
        return ["data_quality must be a dictionary."]

    errors = []
    allowed_keys = {
        "required_columns",
        "numeric_ranges",
        "max_rejected_percentage",
    }

    unexpected_keys = set(config) - allowed_keys
    for key in unexpected_keys:
        errors.append(f"Unsupported data_quality setting: {key}")

    required_columns = config.get("required_columns", [])
    if not isinstance(required_columns, list) or any(
        not isinstance(column, str) or not column.strip() for column in required_columns
    ):
        errors.append(
            "data_quality required_columns must be a list of non-empty strings."
        )

    elif len(required_columns) != len(set(required_columns)):
        errors.append("data_quality required_columns must not contain duplicates.")

    numeric_ranges = config.get("numeric_ranges", {})
    if not isinstance(numeric_ranges, dict):
        errors.append("data_quality numeric_ranges must be a dictionary.")
    else:
        for column, limits in numeric_ranges.items():
            if not isinstance(column, str) or not column.strip():
                errors.append("Numeric range column names must be non-empty strings.")
                continue

            if not isinstance(limits, dict):
                errors.append(f"Numeric range for {column} must be a dictionary.")
                continue

            minimum = limits.get("minimum")
            maximum = limits.get("maximum")

            if isinstance(minimum, bool) or not isinstance(minimum, (int, float)):
                errors.append(f"{column} minimum must be numeric.")

            if isinstance(maximum, bool) or not isinstance(maximum, (int, float)):
                errors.append(f"{column} maximum must be numeric.")

            if (
                isinstance(minimum, (int, float))
                and not isinstance(minimum, bool)
                and isinstance(maximum, (int, float))
                and not isinstance(maximum, bool)
                and minimum > maximum
            ):
                errors.append(f"Minimum cannot exceed maximum for {column}.")

    threshold = config.get("max_rejected_percentage", 0.0)

    if (
        isinstance(threshold, bool)
        or not isinstance(threshold, (int, float))
        or not 0 <= threshold <= 100
    ):
        errors.append("data_quality max_rejected_percentage must be between 0 and 100.")

    return errors


def validate_silver_parameters(name, parameters):
    if not isinstance(parameters, dict):
        return [f"Parameters for {name} must be a dictionary."]

    errors = []

    if name in {"remove_duplicates", "trim_string_columns"}:
        if parameters:
            errors.append(f"{name} does not accept parameters.")

    elif name == "remove_nulls":
        columns = parameters.get("columns")

        if (
            not isinstance(columns, list)
            or not columns
            or any(not isinstance(col, str) or not col.strip() for col in columns)
        ):
            errors.append("remove_nulls requires a non-empty list of column names.")

    elif name == "standardize_categorical_column":
        column = parameters.get("column")

        if not isinstance(column, str) or not column.strip():
            errors.append("standardize_categorical_column requires a column name.")

    elif name == "validate_numeric_range":
        column = parameters.get("column")
        minimum = parameters.get("minimum")
        maximum = parameters.get("maximum")

        if not isinstance(column, str) or not column.strip():
            errors.append("validate_numeric_range requires a column name.")

        if isinstance(minimum, bool) or not isinstance(minimum, (int, float)):
            errors.append("validate_numeric_range minimum must be numeric.")

        if isinstance(maximum, bool) or not isinstance(maximum, (int, float)):
            errors.append("validate_numeric_range maximum must be numeric.")

        if (
            isinstance(minimum, (int, float))
            and not isinstance(minimum, bool)
            and isinstance(maximum, (int, float))
            and not isinstance(maximum, bool)
            and minimum > maximum
        ):
            errors.append("Minimum cannot exceed maximum.")

    return errors


def validate_gold_parameters(name, parameters):
    if not isinstance(parameters, dict):
        return [f"Parameters for {name} must be a dictionary."]

    errors = []

    if name == "aggregate_data":
        group_columns = parameters.get("group_by_columns")
        aggregations = parameters.get("aggregations")

        if (
            not isinstance(group_columns, list)
            or not group_columns
            or any(not isinstance(col, str) or not col.strip() for col in group_columns)
        ):
            errors.append("aggregate_data requires a non-empty group_by_columns list.")

        if not isinstance(aggregations, dict) or not aggregations:
            errors.append(
                "aggregate_data requires a non-empty aggregations dictionary."
            )
        else:
            for output_name, config in aggregations.items():
                if not isinstance(output_name, str) or not output_name.strip():
                    errors.append("Aggregation output names must be non-empty strings.")
                    continue

                if not isinstance(config, dict):
                    errors.append(f"Aggregation '{output_name}' must be a dictionary.")
                    continue

                column = config.get("column")
                function = config.get("function")

                if not isinstance(column, str) or not column.strip():
                    errors.append(
                        f"Aggregation '{output_name}' requires a column name."
                    )

                if function not in SUPPORTED_AGGREGATIONS:
                    errors.append(
                        f"Unsupported aggregation function in '{output_name}'."
                    )

    elif parameters:
        errors.append(f"{name} does not accept parameters.")

    return errors


def validate_pipeline_spec(specification: dict) -> dict:
    errors = []

    if not isinstance(specification, dict):
        return {"status": "FAILED", "errors": ["Specification must be a dictionary."]}

    required_fields = ["pipeline_name", "input_file", "source_format", "layers"]

    for field in required_fields:
        if field not in specification:
            errors.append(f"Missing required field: {field}")

    if "data_quality" in specification:
        errors.extend(validate_data_quality_config(specification["data_quality"]))

    if errors:
        return {"status": "FAILED", "errors": errors}

    for field in ["pipeline_name", "input_file"]:
        value = specification[field]

        if not isinstance(value, str) or not value.strip():
            errors.append(f"{field} must be a non-empty string.")

    source_format = specification["source_format"]

    if not isinstance(source_format, str):
        errors.append("Source format must be a string.")
    elif source_format not in READ_OPERATIONS:
        errors.append("Unsupported source format.")

    layers = specification["layers"]

    if not isinstance(layers, dict):
        errors.append("Layers must be a dictionary.")
        return {"status": "FAILED", "errors": errors}

    required_layers = ["bronze", "silver", "gold"]

    for layer in required_layers:
        if layer not in layers:
            errors.append(f"Missing layer: {layer}")

    unexpected_layers = set(layers.keys()) - set(required_layers)

    for layer in unexpected_layers:
        errors.append(f"Unsupported layer: {layer}")

    if errors:
        return {"status": "FAILED", "errors": errors}

    # BRONZE VALIDATION
    bronze_config = layers["bronze"]

    if not isinstance(bronze_config, dict):
        errors.append("Bronze configuration must be a dictionary.")
    else:
        operations = bronze_config.get("operations")

        if not isinstance(operations, list) or not operations:
            errors.append("Bronze operations must be a non-empty list.")

        elif any(not isinstance(op, str) for op in operations):
            errors.append("Bronze operations must contain only strings.")

        else:
            allowed = get_allowed_operations("bronze")

            for operation in operations:
                if operation not in allowed:
                    errors.append(f"Unsupported operation in bronze: {operation}")

            expected_reader = READ_OPERATIONS.get(source_format)

            if expected_reader and operations != [expected_reader, "write_bronze"]:
                errors.append(
                    "Bronze must execute its reader first and write_bronze last."
                )

    # SILVER VALIDATION
    silver_config = layers["silver"]

    if not isinstance(silver_config, dict):
        errors.append("silver configuration must be a dictionary.")

    else:
        operations = silver_config.get("operations")

        if not isinstance(operations, list) or not operations:
            errors.append("silver operations must be a non-empty list.")

        else:
            allowed = get_allowed_operations("silver")
            legacy_operations = []

            for operation in operations:

                if isinstance(operation, str):
                    legacy_operations.append(operation)

                    if operation not in allowed:
                        errors.append(f"Unsupported operation in silver: {operation}")

                elif isinstance(operation, dict):
                    name = operation.get("name")

                    if not isinstance(name, str) or not name.strip():
                        errors.append("Generic Silver operation requires a valid name.")
                        continue

                    if name not in GENERIC_SILVER_OPERATIONS:
                        errors.append(f"Unsupported generic Silver operation: {name}")
                        continue

                    if name not in allowed:
                        errors.append(f"Unsupported operation in silver: {name}")

                    parameters = operation.get("parameters", {})

                    errors.extend(validate_silver_parameters(name, parameters))

                else:
                    errors.append(
                        "Silver operations must be strings or operation dictionaries."
                    )

            if len(legacy_operations) != len(set(legacy_operations)):
                errors.append("silver contains duplicate legacy operations.")

            if not operations or operations[-1] != "write_silver":
                errors.append("silver must finish with write_silver.")

    # GOLD VALIDATION
    gold_config = layers["gold"]

    if not isinstance(gold_config, dict):
        errors.append("gold configuration must be a dictionary.")

    else:
        operations = gold_config.get("operations")

        if not isinstance(operations, list) or not operations:
            errors.append("gold operations must be a non-empty list.")

        else:
            allowed = get_allowed_operations("gold")

            if operations[-1] != "write_gold":
                errors.append("gold must finish with write_gold.")

            if len(operations) != 2:
                errors.append(
                    "Gold must contain one aggregation operation followed by write_gold."
                )

            elif operations[0] == "aggregate_by_country":
                if operations != ["aggregate_by_country", "write_gold"]:
                    errors.append(
                        "Legacy Gold operations are not in the correct order."
                    )

            elif isinstance(operations[0], dict):
                operation = operations[0]
                name = operation.get("name")

                if name != "aggregate_data":
                    errors.append(f"Unsupported generic Gold operation: {name}")

                elif name not in allowed:
                    errors.append(f"Unsupported operation in gold: {name}")

                else:
                    parameters = operation.get("parameters", {})

                    errors.extend(validate_gold_parameters(name, parameters))

            else:
                errors.append(
                    "Gold must use aggregate_by_country or a generic aggregate_data operation."
                )

    if errors:
        return {"status": "FAILED", "errors": errors}

    return {
        "status": "PASSED",
        "errors": [],
        "message": "Pipeline specification passed validation.",
    }
