from pyspark.sql import DataFrame

from pipeline.medallion.transformations import (
    remove_duplicates,
    remove_nulls,
    trim_string_columns,
    standardize_categorical_column,
    validate_numeric_range,
)


def execute_silver_operations(df: DataFrame, operations: list[dict]) -> DataFrame:
    """
    Execute parameterized generic Silver transformations.
    """

    for operation in operations:

        if not isinstance(operation, dict):
            raise ValueError("Each Silver operation must be a dictionary.")

        name = operation.get("name")
        parameters = operation.get("parameters", {})

        if not isinstance(parameters, dict):
            raise ValueError(f"Parameters for {name} must be a dictionary.")

        print(f"Executing generic Silver operation: {name}")

        if name == "remove_duplicates":
            df = remove_duplicates(df)

        elif name == "remove_nulls":
            columns = parameters.get("columns")

            if not isinstance(columns, list) or not columns:
                raise ValueError("remove_nulls requires a non-empty columns list.")

            df = remove_nulls(df, columns)

        elif name == "trim_string_columns":
            df = trim_string_columns(df)

        elif name == "standardize_categorical_column":
            column = parameters.get("column")

            if not isinstance(column, str) or not column:
                raise ValueError("standardize_categorical_column requires a column.")

            df = standardize_categorical_column(df, column)

        elif name == "validate_numeric_range":
            column = parameters.get("column")
            minimum = parameters.get("minimum")
            maximum = parameters.get("maximum")

            if not isinstance(column, str) or not column:
                raise ValueError("validate_numeric_range requires a column.")

            df = validate_numeric_range(df, column, minimum, maximum)

        else:
            raise ValueError(f"Unsupported generic Silver operation: {name}")

    return df
