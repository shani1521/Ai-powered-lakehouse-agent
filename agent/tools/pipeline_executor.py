import json
import os
import shutil
import tempfile
import uuid

from pathlib import Path, PureWindowsPath

from agent.tools.inspect_tool import calculate_file_hash

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ingestion.reader import read_file

from pipeline.medallion.bronze import write_bronze
from pipeline.medallion.silver import write_silver
from pipeline.medallion.gold import write_gold

from pipeline.medallion.transformations import aggregate_data

from agent.tools.generic_executor import execute_silver_operations
from agent.tools.pipeline_validator import validate_pipeline_spec


def validate_input_path(
    input_path: str,
    specification: dict,
    inspected_path: str | None = None,
) -> str | None:
    """
    Verify that execution uses exactly the file inspected earlier.
    """

    declared_file = specification.get("input_file")

    if not isinstance(declared_file, str) or not declared_file.strip():
        return "Specification must contain a valid input_file."

    declared_path = Path(declared_file)
    windows_path = PureWindowsPath(declared_file)

    if (
        declared_path.is_absolute()
        or windows_path.is_absolute()
        or len(declared_path.parts) != 1
        or declared_file in {".", ".."}
        or "/" in declared_file
        or "\\" in declared_file
    ):
        return "Specification input_file must contain only a filename."

    if not isinstance(inspected_path, str) or not inspected_path.strip():
        return "Execution requires the previously inspected input path."

    try:
        actual_path = Path(input_path).resolve(strict=True)
        expected_path = Path(inspected_path).resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return "Input or inspected path could not be resolved."

    if not actual_path.is_file():
        return f"Input path is not a file: {input_path}"

    if not expected_path.is_file():
        return f"Inspected path is not a file: {inspected_path}"

    if actual_path != expected_path:
        return (
            "Input path mismatch: execution must use the exact "
            "file that was inspected."
        )

    if actual_path.name != declared_file:
        return (
            f"Input file mismatch: specification expects "
            f"'{declared_file}', but execution received '{actual_path.name}'."
        )

    return None


def run_generated_pipeline(
    input_path: str,
    specification: dict,
    approved: bool = False,
    inspected_path: str | None = None,
    inspected_sha256: str | None = None,
) -> dict:
    """
    Execute a validated pipeline specification.

    Features:
    - Explicit approval
    - Pipeline specification validation
    - Input path verification
    - SHA-256 integrity verification
    - Verified temporary input snapshot
    - Dynamic Bronze, Silver and Gold execution
    - Unique versioned output directories
    - Atomic successful-run manifest publication
    """

    if approved is not True:
        return {
            "status": "BLOCKED",
            "execution_mode": "DYNAMIC",
            "message": "Pipeline execution requires explicit approval.",
        }

    spark = None
    snapshot_directory = None

    try:
        # 1. VALIDATION AND SETUP

        validation = validate_pipeline_spec(specification)

        if validation.get("status") != "PASSED":
            return {
                "status": "BLOCKED",
                "execution_mode": "DYNAMIC",
                "message": "Pipeline specification failed validation.",
                "validation": validation,
            }

        input_error = validate_input_path(
            input_path,
            specification,
            inspected_path,
        )

        if input_error:
            return {
                "status": "BLOCKED",
                "execution_mode": "DYNAMIC",
                "message": input_error,
            }

        if not isinstance(inspected_sha256, str) or not inspected_sha256:
            return {
                "status": "BLOCKED",
                "execution_mode": "DYNAMIC",
                "message": (
                    "Execution requires the original inspection SHA-256 fingerprint."
                ),
            }

        input_file = Path(input_path).resolve(strict=True)

        # 2. VERIFY ORIGINAL INPUT

        current_sha256 = calculate_file_hash(str(input_file))

        if current_sha256 != inspected_sha256:
            return {
                "status": "BLOCKED",
                "execution_mode": "DYNAMIC",
                "message": (
                    "Input file integrity check failed: "
                    "file contents have changed since inspection."
                ),
            }

        print("\n========== INPUT INTEGRITY VERIFICATION ==========")
        print("Original input SHA-256 verified.")

        # 3. CREATE VERIFIED SNAPSHOT

        snapshot_directory = tempfile.TemporaryDirectory(prefix="lakehouse_verified_")

        snapshot_path = Path(snapshot_directory.name) / input_file.name

        shutil.copy2(input_file, snapshot_path)

        snapshot_sha256 = calculate_file_hash(str(snapshot_path))

        if snapshot_sha256 != inspected_sha256:
            return {
                "status": "BLOCKED",
                "execution_mode": "DYNAMIC",
                "message": "Input snapshot integrity check failed.",
            }

        print("Verified input snapshot created successfully.")
        print("Snapshot SHA-256 matches original inspection.")

        # 4. CREATE UNIQUE VERSIONED OUTPUT PATHS

        layers = specification["layers"]

        dataset_name = input_file.stem

        output_root = Path("data/output")

        run_id = uuid.uuid4().hex

        run_root = output_root / "runs" / dataset_name / f"run_{run_id}"

        bronze_path = str(run_root / "bronze")
        silver_path = str(run_root / "silver")
        gold_path = str(run_root / "gold")

        print(f"Pipeline run ID: {run_id}")
        print(f"Run output directory: {run_root}")

        # 5. START SPARK

        spark = (
            SparkSession.builder.appName("DynamicLakehouseAgent")
            .master("local[2]")
            .getOrCreate()
        )

        # 6. BRONZE LAYER

        print("\n========== DYNAMIC BRONZE EXECUTION ==========")

        bronze_operations = layers["bronze"]["operations"]

        df = None
        bronze_written = False

        for operation in bronze_operations:
            print(f"Executing Bronze operation: {operation}")

            if operation in ("read_csv", "read_json", "read_parquet"):
                expected_format = {
                    "read_csv": "csv",
                    "read_json": "json",
                    "read_parquet": "parquet",
                }[operation]

                actual_format = specification["source_format"]

                if actual_format != expected_format:
                    raise ValueError(
                        f"{operation} does not match source format {actual_format}."
                    )

                # Spark reads the verified snapshot, not the original file.
                df = read_file(spark, str(snapshot_path))

            elif operation == "write_bronze":
                if df is None:
                    raise ValueError("Cannot write Bronze before reading the input.")

                write_bronze(df, bronze_path)
                bronze_written = True

            else:
                raise ValueError(f"Unsupported Bronze operation: {operation}")

        if not bronze_written:
            raise ValueError("Bronze layer was not written.")

        df = spark.read.parquet(bronze_path)

        # 7. SILVER LAYER

        print("\n========== DYNAMIC SILVER EXECUTION ==========")

        silver_operations = layers["silver"]["operations"]

        silver_written = False

        for operation in silver_operations:
            if isinstance(operation, dict):
                df = execute_silver_operations(df, [operation])

            elif isinstance(operation, str):
                print(f"Executing legacy Silver operation: {operation}")

                if operation == "remove_duplicates":
                    df = df.dropDuplicates()

                elif operation == "remove_null_customer_id":
                    if "customer_id" not in df.columns:
                        raise ValueError(
                            "customer_id column is required for null filtering."
                        )

                    df = df.filter(F.col("customer_id").isNotNull())

                elif operation == "trim_strings":
                    for column_name in ["name", "country"]:
                        if column_name in df.columns:
                            df = df.withColumn(
                                column_name,
                                F.trim(F.col(column_name)),
                            )

                elif operation == "standardize_country":
                    if "country" not in df.columns:
                        raise ValueError(
                            "country column is required for standardization."
                        )

                    df = df.withColumn(
                        "country",
                        F.initcap(F.trim(F.col("country"))),
                    )

                elif operation == "validate_age":
                    if "age" not in df.columns:
                        raise ValueError("age column is required for age validation.")

                    df = df.filter(F.col("age").between(0, 120))

                elif operation == "write_silver":
                    write_silver(df, silver_path)
                    silver_written = True

                else:
                    raise ValueError(f"Unsupported Silver operation: {operation}")

        if not silver_written:
            raise ValueError("Silver layer was not written.")

        df = spark.read.parquet(silver_path)

        # 8. GOLD LAYER

        print("\n========== DYNAMIC GOLD EXECUTION ==========")

        gold_operations = layers["gold"]["operations"]

        gold_written = False

        for operation in gold_operations:
            if isinstance(operation, dict):
                name = operation.get("name")
                parameters = operation.get("parameters", {})

                print(f"Executing generic Gold operation: {name}")

                if name == "aggregate_data":
                    df = aggregate_data(
                        df,
                        group_by_columns=parameters["group_by_columns"],
                        aggregations=parameters["aggregations"],
                    )

                    df = df.orderBy(*parameters["group_by_columns"])

                else:
                    raise ValueError(f"Unsupported generic Gold operation: {name}")

            elif isinstance(operation, str):
                print(f"Executing legacy Gold operation: {operation}")

                if operation == "aggregate_by_country":
                    required_columns = {
                        "country",
                        "customer_id",
                        "age",
                    }

                    missing_columns = required_columns - set(df.columns)

                    if missing_columns:
                        raise ValueError(
                            "Gold aggregation missing columns: "
                            f"{sorted(missing_columns)}"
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
                    write_gold(df, gold_path)
                    gold_written = True

                else:
                    raise ValueError(f"Unsupported Gold operation: {operation}")

        if not gold_written:
            raise ValueError("Gold layer was not written.")

        # 9. PUBLISH SUCCESSFUL RUN

        print("\n========== PUBLISHING PIPELINE RUN ==========")

        current_directory = output_root / "current"
        current_directory.mkdir(parents=True, exist_ok=True)

        manifest_path = current_directory / f"{dataset_name}.json"

        temporary_manifest = current_directory / f".{dataset_name}_{run_id}.tmp"

        manifest = {
            "dataset_name": dataset_name,
            "run_id": run_id,
            "bronze_path": bronze_path,
            "silver_path": silver_path,
            "gold_path": gold_path,
            "status": "SUCCESS",
        }

        try:
            with open(
                temporary_manifest,
                "w",
                encoding="utf-8",
            ) as file:
                json.dump(manifest, file, indent=4)
                file.flush()
                os.fsync(file.fileno())

            # Atomically replace the active-run manifest.
            os.replace(temporary_manifest, manifest_path)

        finally:
            # Remove an unfinished temporary manifest if publication fails.
            if temporary_manifest.exists():
                temporary_manifest.unlink()

        print(f"Published successful run: {run_id}")

        # 10. SUCCESS

        print("\n========== DYNAMIC PIPELINE COMPLETED ==========")

        return {
            "status": "SUCCESS",
            "execution_mode": "DYNAMIC",
            "input_path": str(input_file),
            "snapshot_verified": True,
            "pipeline_name": specification.get("pipeline_name"),
            "run_id": run_id,
            "bronze_path": bronze_path,
            "silver_path": silver_path,
            "gold_path": gold_path,
            "manifest_path": str(manifest_path),
            "message": "Generated pipeline executed successfully.",
        }

    except Exception as error:
        return {
            "status": "FAILED",
            "execution_mode": "DYNAMIC",
            "message": str(error),
        }

    finally:
        if spark is not None:
            spark.stop()

        if snapshot_directory is not None:
            snapshot_directory.cleanup()
