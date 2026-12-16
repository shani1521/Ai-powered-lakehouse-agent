from pyspark.sql import SparkSession

from ingestion.reader import read_file
from data_quality.validator import validate_dataframe
from pipeline.medallion.data_quality import run_data_quality_checks


def test_existing_data_quality_validator(spark):
    df = read_file(spark, "data/input/customers.csv")

    report = validate_dataframe(df)

    assert "total_rows" in report
    assert "null_counts" in report
    assert "duplicate_rows" in report
    assert report["status"] in {"PASSED", "FAILED"}

    print("PASSED: Existing DataFrame quality validator.")


def test_required_columns_and_numeric_ranges(spark):
    data = [
        (1, "Ali", 25),
        (2, None, 30),
        (3, "Sarah", 150),
        (4, "John", 40),
        (4, "John", 40),
    ]

    df = spark.createDataFrame(
        data,
        ["employee_id", "name", "age"],
    )

    cleaned_df, report = run_data_quality_checks(
        df,
        required_columns=["name"],
        numeric_ranges={"age": {"minimum": 0, "maximum": 120}},
        max_rejected_percentage=60.0,
    )

    assert cleaned_df.count() == 2
    assert report["total_rows"] == 5
    assert report["valid_rows"] == 2
    assert report["rejected_rows"] == 3
    assert report["rejected_percentage"] == 60.0
    assert report["status"] == "PASSED"

    print("PASSED: Required columns and numeric range checks.")


def test_rejection_threshold(spark):
    data = [
        (1, "Ali", 25),
        (2, None, 30),
        (3, "Sarah", 150),
        (4, "John", 40),
        (4, "John", 40),
    ]

    df = spark.createDataFrame(
        data,
        ["employee_id", "name", "age"],
    )

    _, report = run_data_quality_checks(
        df,
        required_columns=["name"],
        numeric_ranges={"age": {"minimum": 0, "maximum": 120}},
        max_rejected_percentage=50.0,
    )

    assert report["status"] == "FAILED"

    print("PASSED: Rejection threshold enforcement.")


def test_missing_column_rejected(spark):
    df = spark.createDataFrame(
        [(1, "Ali")],
        ["employee_id", "name"],
    )

    try:
        run_data_quality_checks(
            df,
            required_columns=["missing_column"],
        )
    except ValueError:
        print("PASSED: Missing required column rejected.")
    else:
        raise AssertionError("Missing required column was accepted.")


def main():
    spark = (
        SparkSession.builder.appName("DataQualityTests")
        .master("local[2]")
        .getOrCreate()
    )

    try:
        print("\n========== DATA QUALITY TESTS ==========")

        test_existing_data_quality_validator(spark)
        test_required_columns_and_numeric_ranges(spark)
        test_rejection_threshold(spark)
        test_missing_column_rejected(spark)

        print("\nALL DATA QUALITY TESTS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
