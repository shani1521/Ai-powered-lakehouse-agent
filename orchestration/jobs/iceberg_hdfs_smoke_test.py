from pyspark.sql import SparkSession


def main():
    table_name = "lakehouse.default.airflow_iceberg_smoke_test_v5"

    spark = (
        SparkSession.builder.appName("Iceberg-HDFS-Fresh-Table-Test")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "airflow-scheduler")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.cores.max", "1")
        .config("spark.executor.cores", "1")
        .config("spark.executor.memory", "768m")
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
            "hdfs://host.docker.internal:9000/lakehouse/warehouse",
        )
        .config("spark.hadoop.fs.defaultFS", "hdfs://host.docker.internal:9000")
        .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
        .getOrCreate()
    )

    try:
        spark.sparkContext.setLogLevel("WARN")

        print("\n========== FRESH ICEBERG HDFS TEST ==========", flush=True)
        print("Table:", table_name, flush=True)

        print("STEP 1: Verify HDFS configuration", flush=True)
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        print("NameNode:", hadoop_conf.get("fs.defaultFS"), flush=True)
        print(
            "Use DataNode hostname:",
            hadoop_conf.get("dfs.client.use.datanode.hostname"),
            flush=True,
        )
        print(
            "DataNode hostname:",
            hadoop_conf.get("dfs.datanode.hostname"),
            flush=True,
        )
        print(
            "DataNode address:",
            hadoop_conf.get("dfs.datanode.address"),
            flush=True,
        )

        print("STEP 2: Create namespace", flush=True)
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.default")

        print("STEP 3: Create a NEW Iceberg table", flush=True)
        spark.sql(f"""
            CREATE TABLE {table_name} (
                id BIGINT,
                message STRING
            )
            USING iceberg
        """)

        print("STEP 4: Insert test records", flush=True)
        spark.sql(f"""
            INSERT INTO {table_name}
            VALUES
                (201, 'New HDFS IP verified'),
                (202, 'Fresh Iceberg metadata verified')
        """)

        print("STEP 5: Read records", flush=True)
        spark.sql(f"SELECT * FROM {table_name} ORDER BY id").show(truncate=False)

        print("STEP 6: Verify table location", flush=True)
        spark.sql(f"DESCRIBE EXTENDED {table_name}").filter(
            "col_name = 'Location'"
        ).show(truncate=False)

        print(
            "\nPASS: Fresh Iceberg table successfully written and read on HDFS.",
            flush=True,
        )

    finally:
        print("Stopping Spark session...", flush=True)
        spark.stop()


if __name__ == "__main__":
    main()
