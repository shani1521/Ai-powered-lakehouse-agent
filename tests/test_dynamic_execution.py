from pathlib import Path

from agent.tools.execute_tool import execute_pipeline
from agent.tools.inspect_tool import calculate_file_hash


def main():

    input_path = Path("data/input/customers.csv")
    inspected_path = str(input_path.resolve())
    inspected_sha256 = calculate_file_hash(inspected_path)

    specification = {
        "pipeline_name": "integrity_test_pipeline",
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

    print("\n========== DYNAMIC PIPELINE EXECUTION TEST ==========")

    result = execute_pipeline(
        input_path=str(input_path),
        specification=specification,
        approved=True,
        inspected_path=inspected_path,
        inspected_sha256=inspected_sha256,
    )

    print("\n========== EXECUTION RESULT ==========")
    print(result)

    if result.get("status") == "SUCCESS":
        print("\nTEST PASSED: Dynamic pipeline executed successfully.")
    else:
        print("\nTEST FAILED: Dynamic pipeline execution did not succeed.")
        raise AssertionError(f"Dynamic execution failed: {result}")


if __name__ == "__main__":
    main()
