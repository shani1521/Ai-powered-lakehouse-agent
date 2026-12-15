from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def remove_duplicates(df: DataFrame) -> DataFrame:
    """Remove completely duplicated rows."""
    return df.dropDuplicates()


def remove_nulls(df: DataFrame, columns: list[str]) -> DataFrame:
    """Remove rows containing null values in selected columns."""

    for column in columns:
        if column not in df.columns:
            raise ValueError(f"Column not found: {column}")

        df = df.filter(F.col(column).isNotNull())

    return df


def trim_string_columns(df: DataFrame) -> DataFrame:
    """Trim whitespace from every string column."""

    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            df = df.withColumn(field.name, F.trim(F.col(field.name)))

    return df


def standardize_categorical_column(df: DataFrame, column: str) -> DataFrame:
    """Standardize text capitalization in a categorical column."""

    if column not in df.columns:
        raise ValueError(f"Column not found: {column}")

    return df.withColumn(column, F.initcap(F.trim(F.col(column))))


def validate_numeric_range(
    df: DataFrame, column: str, minimum: float, maximum: float
) -> DataFrame:
    """Keep rows whose selected numeric column is within a range."""

    if column not in df.columns:
        raise ValueError(f"Column not found: {column}")

    if not isinstance(minimum, (int, float)):
        raise ValueError("Minimum must be numeric.")

    if not isinstance(maximum, (int, float)):
        raise ValueError("Maximum must be numeric.")

    if minimum > maximum:
        raise ValueError("Minimum cannot exceed maximum.")

    return df.filter(F.col(column).between(minimum, maximum))


def aggregate_data(
    df: DataFrame, group_by_columns: list[str], aggregations: dict
) -> DataFrame:
    """
    Group data and calculate requested aggregations.

    Supported aggregations:
    count, sum, avg, min, max.
    """

    supported_functions = {
        "count": F.count,
        "sum": F.sum,
        "avg": F.avg,
        "min": F.min,
        "max": F.max,
    }

    if not group_by_columns:
        raise ValueError("At least one grouping column is required.")

    for column in group_by_columns:
        if column not in df.columns:
            raise ValueError(f"Grouping column not found: {column}")

    if not aggregations:
        raise ValueError("At least one aggregation is required.")

    expressions = []

    for output_name, config in aggregations.items():
        column = config.get("column")
        function_name = config.get("function")

        if function_name not in supported_functions:
            raise ValueError(f"Unsupported aggregation: {function_name}")

        if column not in df.columns:
            raise ValueError(f"Aggregation column not found: {column}")

        expression = supported_functions[function_name](column)

        expressions.append(expression.alias(output_name))

    return df.groupBy(*group_by_columns).agg(*expressions)
