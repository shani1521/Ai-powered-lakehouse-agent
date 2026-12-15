from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_dataframe(df: DataFrame) -> dict:
    """
    Run basic data quality checks on a Spark DataFrame.
    """

    total_rows = df.count()

    # Check null values in every column
    null_counts = {}

    for column in df.columns:
        null_count = df.filter(F.col(column).isNull()).count()

        null_counts[column] = null_count

    # Check duplicate rows
    distinct_rows = df.dropDuplicates().count()
    duplicate_count = total_rows - distinct_rows

    # Determine validation status
    has_nulls = any(count > 0 for count in null_counts.values())
    has_duplicates = duplicate_count > 0

    status = "FAILED" if has_nulls or has_duplicates else "PASSED"

    return {
        "total_rows": total_rows,
        "null_counts": null_counts,
        "duplicate_rows": duplicate_count,
        "status": status,
    }
