from pathlib import Path

from agent.tools.execute_tool import execute_pipeline
from agent.tools.inspect_tool import calculate_file_hash


def main():

    input_path = Path("data/input/customers.csv")
    inspected_path = str(input_path.resolve())
    inspected_sha256 = calculate_file_hash(inspected_path)

    invalid_specification = {
        "pipeline_name": "invalid_customer_pipeline",
        "input_file": "customers.csv",
        "source_format": "csv",
        "layers": {
            "bronze": {"operations": ["read_csv", "write_bronze"]},
            "silver": {
                "operations": [
                    "delete_entire_database",
                    "write_silver",
                ]
            },
            "gold": {
                "operations": [
                    "aggregate_by_country",
                    "write_gold",
                ]
            },
        },
    }

    print("\n========== INVALID PIPELINE EXECUTION TEST ==========")

    result = execute_pipeline(
        input_path=str(input_path),
        specification=invalid_specification,
        approved=True,
        inspected_path=inspected_path,
        inspected_sha256=inspected_sha256,
    )

    print("\n========== EXECUTION RESULT ==========")
    print(result)

    assert (
        result.get("status") == "BLOCKED"
    ), f"Invalid pipeline was not blocked: {result}"

    print("\nTEST PASSED: Invalid pipeline was blocked.")


if __name__ == "__main__":
    main()
