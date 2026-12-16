from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder.appName("Airflow-Iceberg-HDFS-Integration-Test")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            "spark.sql.catalog.lakehouse",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config(
            "spark.sql.catalog.lakehouse.warehouse",
            "hdfs://10.5.16.50:9000/lakehouse/warehouse",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("\n========== ICEBERG HDFS TEST ==========")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.default")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS
        lakehouse.default.airflow_iceberg_smoke_test (
            id BIGINT,
            message STRING
        )
        USING iceberg
    """)

    spark.sql("""
        INSERT INTO lakehouse.default.airflow_iceberg_smoke_test
        VALUES (1, 'Airflow Spark Iceberg HDFS integration successful')
    """)

    print("\n========== READ ICEBERG TABLE ==========")

    spark.sql("""
        SELECT * FROM lakehouse.default.airflow_iceberg_smoke_test
    """).show(truncate=False)

    print("\n========== TABLE LOCATION ==========")

    spark.sql("""
        DESCRIBE EXTENDED lakehouse.default.airflow_iceberg_smoke_test
    """).filter("col_name = 'Location'").show(truncate=False)

    print("\nPASS: Spark wrote and read an Iceberg table.")

    spark.stop()


if __name__ == "__main__":
    main()
