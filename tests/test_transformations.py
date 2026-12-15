from pyspark.sql import SparkSession

from pipeline.medallion.transformations import (
    remove_duplicates,
    remove_nulls,
    trim_string_columns,
    standardize_categorical_column,
    validate_numeric_range,
    aggregate_data,
)


def main():
    spark = (
        SparkSession.builder.appName("GenericTransformationTests")
        .master("local[2]")
        .getOrCreate()
    )

    try:
        data = [
            (1, " Ali ", " pakistan ", 25, 1000.0),
            (2, " John ", " belgium ", 30, 2000.0),
            (3, " Sarah ", " germany ", 28, 1500.0),
            (4, " Ahmed ", " pakistan ", 35, 3000.0),
            (5, " Emma ", " belgium ", 22, 2500.0),
            (5, " Emma ", " belgium ", 22, 2500.0),
            (6, " David ", None, 40, 1800.0),
            (7, " Lisa ", " france ", 150, 2200.0),
        ]

        columns = ["employee_id", "name", "department", "age", "salary"]

        df = spark.createDataFrame(data, columns)

        print("\n========== ORIGINAL DATA ==========")
        df.show()

        print("\nTEST 1: Remove duplicates")
        df = remove_duplicates(df)
        print("Rows after duplicate removal:", df.count())

        print("\nTEST 2: Remove null departments")
        df = remove_nulls(df, ["department"])
        print("Rows after null removal:", df.count())

        print("\nTEST 3: Trim all string columns")
        df = trim_string_columns(df)
        df.show()

        print("\nTEST 4: Standardize department")
        df = standardize_categorical_column(df, "department")
        df.show()

        print("\nTEST 5: Validate age range")
        df = validate_numeric_range(df, "age", 0, 120)
        print("Rows after age validation:", df.count())

        print("\nTEST 6: Aggregate salary by department")

        result = aggregate_data(
            df,
            group_by_columns=["department"],
            aggregations={
                "employee_count": {"column": "employee_id", "function": "count"},
                "average_salary": {"column": "salary", "function": "avg"},
                "maximum_salary": {"column": "salary", "function": "max"},
            },
        )

        result.show()

        print("\nALL TRANSFORMATION TESTS COMPLETED SUCCESSFULLY")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
