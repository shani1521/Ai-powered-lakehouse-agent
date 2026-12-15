
from pathlib import Path
from tempfile import TemporaryDirectory

from agent.tools.inspect_tool import calculate_file_hash
from agent.tools.pipeline_executor import run_generated_pipeline


def main():


    print("\n========== FILE INTEGRITY TEST ==========")

    with TemporaryDirectory() as temp_dir:

        input_path = Path(temp_dir) / "customers.csv"

        input_path.write_text(
            "customer_id,name,age,country\n"
            "1,Ali,25,Belgium\n"
            "2,John,30,Germany\n",
            encoding="utf-8",
        )

        resolved_path = str(input_path.resolve())

        original_hash = calculate_file_hash(resolved_path)

        print("Original SHA-256:", original_hash)

        # Modify the file after inspection.
        input_path.write_text(
            "customer_id,name,age,country\n"
            "1,Ali,25,Belgium\n"
            "2,John,30,Germany\n"
            "3,Sarah,28,France\n",
            encoding="utf-8",
        )

        changed_hash = calculate_file_hash(resolved_path)

        print("Changed SHA-256:", changed_hash)

        assert original_hash != changed_hash, (
            "Test setup failed: file hash did not change."
        )

        specification = {
            "pipeline_name": "integrity_test_pipeline",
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

        result = run_generated_pipeline(
            input_path=resolved_path,
            specification=specification,
            inspected_path=resolved_path,
            inspected_sha256=original_hash,
            approved=True,
        )

        print("\n========== INTEGRITY CHECK RESULT ==========")
        print(result)

        assert result.get("status") == "BLOCKED", (
            f"Changed input file was not blocked: {result}"
        )

        assert "integrity check failed" in result.get(
            "message", ""
        ).lower(), f"Unexpected blocking reason: {result}"

        print("\nPASSED: Modified input file was blocked.")


if __name__ == "__main__":
    main()

