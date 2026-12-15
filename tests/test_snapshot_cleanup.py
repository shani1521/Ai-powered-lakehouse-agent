from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import tempfile

from agent.tools.inspect_tool import calculate_file_hash
from agent.tools.pipeline_executor import run_generated_pipeline


def main():
    print("\n========== SNAPSHOT FAILURE CLEANUP TEST ==========")

    with TemporaryDirectory() as temp_dir:
        input_path = Path(temp_dir) / "customers.csv"

        input_path.write_text(
            "customer_id,name,age,country\n"
            "1,Ali,25,Belgium\n"
            "2,John,30,Germany\n",
            encoding="utf-8",
        )

        resolved_path = str(input_path.resolve())
        inspected_hash = calculate_file_hash(resolved_path)

        specification = {
            "pipeline_name": "snapshot_failure_cleanup_test",
            "input_file": "customers.csv",
            "source_format": "csv",
            "layers": {
                "bronze": {
                    "operations": ["read_csv", "write_bronze"]
                },
                "silver": {
                    "operations": ["write_silver"]
                },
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

        with (
            patch(
                "agent.tools.pipeline_executor.tempfile.TemporaryDirectory",
                side_effect=track_snapshot,
            ),
            patch(
                "agent.tools.pipeline_executor.read_file",
                side_effect=RuntimeError("Simulated Spark read failure"),
            ),
        ):
            result = run_generated_pipeline(
                input_path=resolved_path,
                specification=specification,
                inspected_path=resolved_path,
                inspected_sha256=inspected_hash,
                approved=True,
            )

        print("\nExecution result:", result)

        assert result.get("status") == "FAILED", (
            f"Expected execution failure: {result}"
        )

        assert len(created_snapshots) == 1

        assert not created_snapshots[0].exists(), (
            "Snapshot directory was not cleaned after execution failure."
        )

        print("PASSED: Simulated execution failure was captured.")
        print("PASSED: Snapshot directory was deleted after failure.")


if __name__ == "__main__":
    main()
