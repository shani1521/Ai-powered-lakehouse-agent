from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def run_data_quality_checks(
    df: DataFrame,
    required_columns: list[str] | None = None,
    numeric_ranges: dict | None = None,
    max_rejected_percentage: float = 0.0,
) -> tuple[DataFrame, dict]:
    """
    Validate a DataFrame and produce a data quality report.

    Checks:
    - Required columns exist.
    - Required columns contain no null values.
    - Numeric columns satisfy configured ranges.
    - Duplicate rows are detected and removed.
    - Rejected row percentage stays within the configured threshold.

    Returns:
        (valid_dataframe, quality_report)
    """

    required_columns = required_columns or []
    numeric_ranges = numeric_ranges or {}

    if not isinstance(required_columns, list):
        raise ValueError("required_columns must be a list.")

    if not isinstance(numeric_ranges, dict):
        raise ValueError("numeric_ranges must be a dictionary.")

    if (
        isinstance(max_rejected_percentage, bool)
        or not isinstance(max_rejected_percentage, (int, float))
        or not 0 <= max_rejected_percentage <= 100
    ):
        raise ValueError("max_rejected_percentage must be between 0 and 100.")

    # Validate configured column names.

    for column in required_columns:
        if not isinstance(column, str) or not column.strip():
            raise ValueError("Required column names must be non-empty strings.")

        if column not in df.columns:
            raise ValueError(f"Required column not found: {column}")

    for column, limits in numeric_ranges.items():
        if column not in df.columns:
            raise ValueError(f"Numeric range column not found: {column}")

        if not isinstance(limits, dict):
            raise ValueError(
                f"Numeric range configuration for {column} must be a dictionary."
            )

        minimum = limits.get("minimum")
        maximum = limits.get("maximum")

        for label, value in (
            ("minimum", minimum),
            ("maximum", maximum),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{column} {label} must be numeric.")

        if minimum > maximum:
            raise ValueError(f"Minimum cannot exceed maximum for {column}.")

    # Calculate original row count.

    total_rows = df.count()

    # Build a combined validity condition.

    valid_condition = F.lit(True)

    checks = []

    # Required column null checks.

    for column in required_columns:
        null_count = df.filter(F.col(column).isNull()).count()

        valid_condition = valid_condition & F.col(column).isNotNull()

        checks.append(
            {
                "check": "required_column",
                "column": column,
                "null_count": null_count,
                "status": "PASSED" if null_count == 0 else "FAILED",
            }
        )

    # Numeric range checks.

    for column, limits in numeric_ranges.items():
        minimum = limits["minimum"]
        maximum = limits["maximum"]

        invalid_count = df.filter(
            F.col(column).isNull() | ~F.col(column).between(minimum, maximum)
        ).count()

        valid_condition = valid_condition & F.col(column).between(minimum, maximum)

        checks.append(
            {
                "check": "numeric_range",
                "column": column,
                "minimum": minimum,
                "maximum": maximum,
                "invalid_count": invalid_count,
                "status": "PASSED" if invalid_count == 0 else "FAILED",
            }
        )

    # Remove invalid rows.

    valid_df = df.filter(valid_condition)

    # Detect and remove duplicate rows.

    rows_before_deduplication = valid_df.count()

    valid_df = valid_df.dropDuplicates()

    valid_rows = valid_df.count()

    duplicate_count = rows_before_deduplication - valid_rows

    checks.append(
        {
            "check": "duplicate_detection",
            "duplicate_count": duplicate_count,
            "status": "PASSED" if duplicate_count == 0 else "FAILED",
        }
    )

    rejected_rows = total_rows - valid_rows

    rejected_percentage = (rejected_rows / total_rows) * 100 if total_rows > 0 else 0.0

    threshold_passed = rejected_percentage <= max_rejected_percentage

    checks.append(
        {
            "check": "rejection_threshold",
            "maximum_allowed_percentage": max_rejected_percentage,
            "actual_percentage": round(rejected_percentage, 2),
            "status": "PASSED" if threshold_passed else "FAILED",
        }
    )

    report = {
        "status": "PASSED" if threshold_passed else "FAILED",
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "rejected_percentage": round(rejected_percentage, 2),
        "max_rejected_percentage": max_rejected_percentage,
        "checks": checks,
    }

    print("\n========== DATA QUALITY REPORT ==========")
    print(report)

    return valid_df, report
