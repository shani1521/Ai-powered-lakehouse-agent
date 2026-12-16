from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import shutil
import tempfile

from agent.tools.inspect_tool import calculate_file_hash
from agent.tools.pipeline_executor import run_generated_pipeline


def main():
    print("\n========== SNAPSHOT ISOLATION TEST ==========")

    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        input_path = root / "customers.csv"

        input_path.write_text(
            "customer_id,name,age,country\n" "1,Ali,25,Belgium\n" "2,John,30,Germany\n",
            encoding="utf-8",
        )

        inspected_path = str(input_path.resolve())
        inspected_hash = calculate_file_hash(inspected_path)

        specification = {
            "pipeline_name": "snapshot_isolation_test",
            "input_file": "customers.csv",
            "source_format": "csv",
            "layers": {
                "bronze": {"operations": ["read_csv", "write_bronze"]},
                "silver": {"operations": ["write_silver"]},
                "gold": {
                    "operations": [
                        {
                            "name": "aggregate_data",
                            "parameters": {
                                "group_by_columns": ["country"],
                                "aggregations": {
                                    "total_customers": {
                                        "column": "customer_id",
                                        "function": "count",
                                    }
                                },
                            },
                        },
                        "write_gold",
                    ]
                },
            },
        }

        created_snapshots = []
        original_temp_directory = tempfile.TemporaryDirectory

        def track_snapshot(*args, **kwargs):
            snapshot = original_temp_directory(*args, **kwargs)
            created_snapshots.append(Path(snapshot.name))
            return snapshot

        original_copy = shutil.copy2

        def copy_then_modify_original(source, destination, *args, **kwargs):
            result = original_copy(source, destination, *args, **kwargs)

            Path(source).write_text(
                "customer_id,name,age,country\n" "99,Changed,99,ChangedCountry\n",
                encoding="utf-8",
            )
            return result

        with (
            patch(
                "agent.tools.pipeline_executor.tempfile.TemporaryDirectory",
                side_effect=track_snapshot,
            ),
            patch(
                "agent.tools.pipeline_executor.shutil.copy2",
                side_effect=copy_then_modify_original,
            ),
        ):
            result = run_generated_pipeline(
                input_path=inspected_path,
                specification=specification,
                inspected_path=inspected_path,
                inspected_sha256=inspected_hash,
                approved=True,
            )

        print("\n========== SNAPSHOT EXECUTION RESULT ==========")
        print(result)

        assert result.get("status") == "SUCCESS", f"Snapshot execution failed: {result}"
        assert result.get("snapshot_verified") is True
        assert len(created_snapshots) == 1

        assert not created_snapshots[
            0
        ].exists(), "Snapshot directory was not cleaned after successful execution."

        print("PASSED: Original file modification did not prevent snapshot execution.")
        print("PASSED: Temporary snapshot was deleted after success.")

        gold_path = Path(result["gold_path"])
        assert gold_path.exists(), "Gold output was not created."

        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.appName("SnapshotIsolationVerification")
            .master("local[2]")
            .getOrCreate()
        )

        try:
            gold_df = spark.read.parquet(str(gold_path))

            actual_rows = {
                row["country"]: row["total_customers"] for row in gold_df.collect()
            }

            expected_rows = {
                "Belgium": 1,
                "Germany": 1,
            }

            assert actual_rows == expected_rows, (
                f"Snapshot data mismatch. Expected {expected_rows}, "
                f"received {actual_rows}"
            )

            print("PASSED: Gold contains the original snapshot data.")
            print("PASSED: Modified original data was not processed.")

        finally:
            spark.stop()


if __name__ == "__main__":
    main()
