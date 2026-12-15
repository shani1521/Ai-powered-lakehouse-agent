from pathlib import Path

from pyspark.sql import SparkSession

from agent.tools.pipeline_executor import run_generated_pipeline
from agent.tools.inspect_tool import calculate_file_hash


def main():

    input_path = Path("data/input/employees.csv")

    input_path.parent.mkdir(parents=True, exist_ok=True)

    input_path.write_text(
        """employee_id,name,department,age,salary
1, Ali , engineering ,25,3000
2, John , sales ,30,4000
2, John , sales ,30,4000
3, Sarah ,,28,5000
4, Ahmed , engineering ,150,6000
5, Emma , sales ,22,3500
6, David , engineering ,35,4500
""",
        encoding="utf-8",
    )

    resolved_input_path = str(input_path.resolve())
    inspected_sha256 = calculate_file_hash(resolved_input_path)

    specification = {
        "pipeline_name": "generic_employee_pipeline",
        "input_file": "employees.csv",
        "source_format": "csv",
        "layers": {
            "bronze": {"operations": ["read_csv", "write_bronze"]},
            "silver": {
                "operations": [
                    {"name": "remove_duplicates"},
                    {
                        "name": "remove_nulls",
                        "parameters": {"columns": ["department"]},
                    },
                    {"name": "trim_string_columns"},
                    {
                        "name": "standardize_categorical_column",
                        "parameters": {"column": "department"},
                    },
                    {
                        "name": "validate_numeric_range",
                        "parameters": {
                            "column": "age",
                            "minimum": 0,
                            "maximum": 120,
                        },
                    },
                    "write_silver",
                ]
            },
            "gold": {
                "operations": [
                    {
                        "name": "aggregate_data",
                        "parameters": {
                            "group_by_columns": ["department"],
                            "aggregations": {
                                "total_employees": {
                                    "column": "employee_id",
                                    "function": "count",
                                },
                                "average_salary": {
                                    "column": "salary",
                                    "function": "avg",
                                },
                            },
                        },
                    },
                    "write_gold",
                ]
            },
        },
    }

    print("\n========== GENERIC PIPELINE EXECUTION TEST ==========")

    blocked_result = run_generated_pipeline(
        input_path=resolved_input_path,
        specification=specification,
        inspected_path=resolved_input_path,
        inspected_sha256=inspected_sha256,
        approved=False,
    )

    assert blocked_result["status"] == "BLOCKED"
    print("PASSED: Direct execution without approval was blocked.")

    result = run_generated_pipeline(
        input_path=resolved_input_path,
        specification=specification,
        inspected_path=resolved_input_path,
        inspected_sha256=inspected_sha256,
        approved=True,
    )

    print("\n========== EXECUTION RESULT ==========")
    print(result)

    assert result["status"] == "SUCCESS", f"Pipeline failed: {result}"

    print("\n========== VERIFYING GOLD DATA ==========")

    spark = (
        SparkSession.builder.appName("VerifyGenericEmployeePipeline")
        .master("local[2]")
        .getOrCreate()
    )

    try:
        gold_df = spark.read.parquet(result["gold_path"])
        gold_df.show()

        rows = {
            row["department"]: (
                row["total_employees"],
                row["average_salary"],
            )
            for row in gold_df.collect()
        }

        expected = {
            "Engineering": (2, 3750.0),
            "Sales": (2, 3750.0),
        }

        assert (
            rows == expected
        ), f"Unexpected Gold results. Expected {expected}, got {rows}"

        print("\nGENERIC PIPELINE EXECUTION TEST PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
