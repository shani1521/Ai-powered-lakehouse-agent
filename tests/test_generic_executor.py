from pyspark.sql import SparkSession

from agent.tools.generic_executor import execute_silver_operations


def main():
    spark = (
        SparkSession.builder.appName("GenericExecutorTest")
        .master("local[2]")
        .getOrCreate()
    )

    try:
        data = [
            (1, " Ali ", " pakistan ", 25),
            (2, " John ", " belgium ", 30),
            (2, " John ", " belgium ", 30),
            (3, " Sarah ", None, 28),
            (4, " Ahmed ", " pakistan ", 150),
        ]

        columns = ["id", "name", "country", "age"]

        df = spark.createDataFrame(data, columns)

        operations = [
            {"name": "remove_duplicates"},
            {"name": "remove_nulls", "parameters": {"columns": ["country"]}},
            {"name": "trim_string_columns"},
            {
                "name": "standardize_categorical_column",
                "parameters": {"column": "country"},
            },
            {
                "name": "validate_numeric_range",
                "parameters": {"column": "age", "minimum": 0, "maximum": 120},
            },
        ]

        print("\n========== GENERIC EXECUTOR TEST ==========")

        print("\nOriginal data:")
        df.show()

        result = execute_silver_operations(df, operations)

        print("\nTransformed data:")
        result.show()

        print("Final row count:", result.count())

        assert result.count() == 2

        print("\nGENERIC EXECUTOR TEST PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
