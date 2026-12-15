from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder.appName("Gold Statistics Test")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        path = "data/output/gold/customer_summary"

        df = spark.read.parquet(path)

        print("\n========== GOLD STATISTICS ==========")
        df.show(truncate=False)
        df.printSchema()

        expected_columns = {
            "country",
            "total_customers",
            "total_age",
            "average_age",
            "minimum_age",
            "maximum_age",
        }

        actual_columns = set(df.columns)

        missing = expected_columns - actual_columns

        assert not missing, f"Missing Gold columns: {missing}"

        results = {row["country"]: row.asDict() for row in df.collect()}

        expected = {
            "Belgium": (2, 52, 26.0, 22, 30),
            "Germany": (1, 28, 28.0, 28, 28),
            "Pakistan": (2, 60, 30.0, 25, 35),
        }

        for country, values in expected.items():
            row = results[country]

            actual = (
                row["total_customers"],
                row["total_age"],
                float(row["average_age"]),
                row["minimum_age"],
                row["maximum_age"],
            )

            assert actual == values, f"{country}: expected {values}, got {actual}"

        print("\nALL GOLD STATISTICS VERIFIED")
        print("GOLD STATISTICS TEST PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
