import argparse
import hashlib
import json
import re
from pathlib import PurePosixPath

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.medallion.data_quality import run_data_quality_checks
from pipeline.medallion.transformations import (
    remove_duplicates,
    remove_nulls,
    trim_string_columns,
    standardize_categorical_column,
    validate_numeric_range,
    aggregate_data,
)


def calculate_hdfs_sha256(spark, hdfs_path):
    """Calculate SHA-256 directly from an HDFS file stream."""
    jvm = spark.sparkContext._jvm
    configuration = spark.sparkContext._jsc.hadoopConfiguration()

    path = jvm.org.apache.hadoop.fs.Path(hdfs_path)
    filesystem = path.getFileSystem(configuration)

    if not filesystem.exists(path):
        raise FileNotFoundError(f"HDFS input does not exist: {hdfs_path}")

    digest = jvm.java.security.MessageDigest.getInstance("SHA-256")
    raw_stream = filesystem.open(path)
    digest_stream = jvm.java.security.DigestInputStream(raw_stream, digest)

    buffer = spark.sparkContext._gateway.new_array(jvm.byte, 1024 * 1024)

    try:
        while digest_stream.read(buffer) != -1:
            pass
    finally:
        digest_stream.close()

    digest_bytes = digest.digest()

    return "".join(
        f"{int(digest_bytes[i]) & 255:02x}" for i in range(len(digest_bytes))
    )


def read_input(spark, input_path, source_format):
    readers = {
        "csv": lambda: (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(input_path)
        ),
        "json": lambda: spark.read.json(input_path),
        "parquet": lambda: spark.read.parquet(input_path),
    }

    if source_format not in readers:
        raise ValueError(f"Unsupported source format: {source_format}")

    return readers[source_format]()


def execute_silver(df, operations):
    for operation in operations:
        if isinstance(operation, dict):
            name = operation.get("name")
            parameters = operation.get("parameters", {})

            if name == "remove_duplicates":
                df = remove_duplicates(df)

            elif name == "remove_nulls":
                df = remove_nulls(df, parameters["columns"])

            elif name == "trim_string_columns":
                df = trim_string_columns(df)

            elif name == "standardize_categorical_column":
                df = standardize_categorical_column(df, parameters["column"])

            elif name == "validate_numeric_range":
                df = validate_numeric_range(
                    df,
                    parameters["column"],
                    parameters["minimum"],
                    parameters["maximum"],
                )

            else:
                raise ValueError(f"Unsupported generic Silver operation: {name}")

        elif isinstance(operation, str):
            if operation == "remove_duplicates":
                df = df.dropDuplicates()

            elif operation == "remove_null_customer_id":
                if "customer_id" not in df.columns:
                    raise ValueError("customer_id column is required.")
                df = df.filter(F.col("customer_id").isNotNull())

            elif operation == "trim_strings":
                for column in ("name", "country"):
                    if column in df.columns:
                        df = df.withColumn(column, F.trim(F.col(column)))

            elif operation == "standardize_country":
                if "country" not in df.columns:
                    raise ValueError("country column is required.")
                df = df.withColumn(
                    "country",
                    F.initcap(F.trim(F.col("country"))),
                )

            elif operation == "validate_age":
                if "age" not in df.columns:
                    raise ValueError("age column is required.")
                df = df.filter(F.col("age").between(0, 120))

            elif operation == "write_silver":
                continue

            else:
                raise ValueError(f"Unsupported legacy Silver operation: {operation}")

        else:
            raise ValueError(f"Invalid Silver operation: {operation}")

    return df


def execute_gold(df, operations):
    for operation in operations:
        if isinstance(operation, dict):
            name = operation.get("name")
            parameters = operation.get("parameters", {})

            if name != "aggregate_data":
                raise ValueError(f"Unsupported Gold operation: {name}")

            df = aggregate_data(
                df,
                group_by_columns=parameters["group_by_columns"],
                aggregations=parameters["aggregations"],
            )
            df = df.orderBy(*parameters["group_by_columns"])

        elif isinstance(operation, str):
            if operation == "aggregate_by_country":
                required = {"country", "customer_id", "age"}
                missing = required - set(df.columns)

                if missing:
                    raise ValueError(
                        f"Gold aggregation missing columns: {sorted(missing)}"
                    )

                df = (
                    df.groupBy("country")
                    .agg(
                        F.count("customer_id").alias("total_customers"),
                        F.round(F.avg("age"), 2).alias("average_age"),
                        F.min("age").alias("minimum_age"),
                        F.max("age").alias("maximum_age"),
                    )
                    .orderBy("country")
                )

            elif operation == "write_gold":
                continue

            else:
                raise ValueError(f"Unsupported legacy Gold operation: {operation}")

        else:
            raise ValueError(f"Invalid Gold operation: {operation}")

    return df


def safe_identifier(value):
    result = re.sub(r"[^a-zA-Z0-9_]", "_", value.lower())
    result = re.sub(r"_+", "_", result).strip("_")

    if not result:
        result = "dataset"

    if result[0].isdigit():
        result = f"dataset_{result}"

    return result[:100]


def write_iceberg_table(df, table_name):
    df.writeTo(table_name).using("iceberg").create()


def verify_iceberg_snapshot(spark, table_name):
    """Verify that an Iceberg table has a committed snapshot."""
    snapshots_table = f"{table_name}.snapshots"
    snapshots = spark.sql(f"""
        SELECT snapshot_id, committed_at
        FROM {snapshots_table}
        ORDER BY committed_at DESC
        LIMIT 1
        """).collect()

    if not snapshots:
        raise RuntimeError(f"Iceberg snapshot verification failed: {table_name}")

    snapshot = snapshots[0]
    snapshot_id = snapshot["snapshot_id"]

    if snapshot_id is None:
        raise RuntimeError(
            f"Iceberg snapshot verification failed: {table_name} has no snapshot_id."
        )

    return {
        "table": table_name,
        "snapshot_id": snapshot_id,
        "committed_at": str(snapshot["committed_at"]),
        "verified": True,
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--input-path", required=True)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--spec-json", required=True)
    parser.add_argument("--run-id", required=True)

    args = parser.parse_args()

    specification = json.loads(args.spec_json)

    source_format = specification["source_format"]
    layers = specification["layers"]

    if source_format not in {"csv", "json", "parquet"}:
        raise ValueError("Unsupported source format.")

    expected_reader = f"read_{source_format}"
    bronze_operations = layers["bronze"]["operations"]

    if bronze_operations != [expected_reader, "write_bronze"]:
        raise ValueError("Invalid Bronze operations.")

    if layers["silver"]["operations"][-1] != "write_silver":
        raise ValueError("Silver must finish with write_silver.")

    if layers["gold"]["operations"][-1] != "write_gold":
        raise ValueError("Gold must finish with write_gold.")

    spark = (
        SparkSession.builder.appName("Lakehouse-Agent-Pipeline")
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
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n========== VERIFY HDFS INPUT ==========")

        actual_sha256 = calculate_hdfs_sha256(spark, args.input_path)

        if actual_sha256.lower() != args.expected_sha256.lower():
            raise ValueError("HDFS input SHA-256 does not match the inspected file.")

        print("PASS: HDFS input SHA-256 verified.")

        dataset_name = safe_identifier(PurePosixPath(args.input_path).stem)
        run_identifier = safe_identifier(args.run_id)

        prefix = f"{dataset_name}_{run_identifier}"

        bronze_table = f"lakehouse.default.bronze_{prefix}"
        silver_table = f"lakehouse.default.silver_{prefix}"
        gold_table = f"lakehouse.default.gold_{prefix}"

        spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.default")

        print("\n========== BRONZE ==========")

        bronze_df = read_input(spark, args.input_path, source_format)

        write_iceberg_table(bronze_df, bronze_table)

        print(f"Bronze table: {bronze_table}")

        print("\n========== DATA QUALITY ==========")

        quality_report = None
        silver_df = spark.table(bronze_table)

        quality_config = specification.get("data_quality")

        if quality_config is not None:
            silver_df, quality_report = run_data_quality_checks(
                silver_df,
                required_columns=quality_config.get("required_columns", []),
                numeric_ranges=quality_config.get("numeric_ranges", {}),
                max_rejected_percentage=quality_config.get(
                    "max_rejected_percentage", 0.0
                ),
            )

            print("LAKEHOUSE_DATA_QUALITY_RESULT=" + json.dumps(quality_report))

            if quality_report["status"] != "PASSED":
                raise RuntimeError(
                    "Data quality threshold failed. "
                    f"Rejected {quality_report['rejected_percentage']}% of rows; "
                    f"maximum allowed is "
                    f"{quality_report['max_rejected_percentage']}%."
                )
        else:
            print("No data quality configuration supplied. Skipping checks.")

        print("\n========== SILVER ==========")

        silver_df = execute_silver(
            silver_df,
            layers["silver"]["operations"],
        )

        write_iceberg_table(silver_df, silver_table)

        print(f"Silver table: {silver_table}")

        print("\n========== GOLD ==========")

        gold_df = spark.table(silver_table)

        gold_df = execute_gold(
            gold_df,
            layers["gold"]["operations"],
        )

        write_iceberg_table(gold_df, gold_table)

        print(f"Gold table: {gold_table}")

        print("\n========== VERIFY OUTPUT TABLES ==========")

        snapshot_verification = {
            "bronze": verify_iceberg_snapshot(spark, bronze_table),
            "silver": verify_iceberg_snapshot(spark, silver_table),
            "gold": verify_iceberg_snapshot(spark, gold_table),
        }

        snapshot_verified = all(
            item["verified"] for item in snapshot_verification.values()
        )

        if not snapshot_verified:
            raise RuntimeError("One or more Iceberg snapshots could not be verified.")

        for table_name in (bronze_table, silver_table, gold_table):
            spark.table(table_name).limit(1).show(truncate=False)

        print("PASS: All three Iceberg snapshots verified.")
        print(json.dumps(snapshot_verification, indent=2))

        result = {
            "status": "SUCCESS",
            "run_id": args.run_id,
            "dataset_name": dataset_name,
            "input_path": args.input_path,
            "input_sha256": actual_sha256,
            "bronze_table": bronze_table,
            "silver_table": silver_table,
            "gold_table": gold_table,
            "data_quality_report": quality_report,
            "snapshot_verified": snapshot_verified,
            "snapshot_verification": snapshot_verification,
        }

        print("\n========== PIPELINE RESULT ==========")
        print("LAKEHOUSE_PIPELINE_RESULT=" + json.dumps(result))

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
