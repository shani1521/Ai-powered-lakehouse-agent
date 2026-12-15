from pathlib import Path

from langgraph.types import Command
from pyspark.sql import SparkSession

from agent.graph import build_agent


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

    request = {
        "user_request": """
        Build a data pipeline for employees.csv.

        Requirements:
        - Ingest employee data.
        - Remove duplicate records.
        - Remove rows with missing department values.
        - Trim whitespace from string columns.
        - Standardize department names.
        - Calculate employee count and average salary by department.
        """,
        "file_path": str(input_path),
    }

    agent = build_agent()

    config = {"configurable": {"thread_id": "employee-ai-pipeline-test"}}

    print("\n========== AI EMPLOYEE PIPELINE TEST ==========")
    print("\nStarting agent...")

    result = agent.invoke(request, config=config)

    # Verify that the agent reached the approval checkpoint.
    if "__interrupt__" not in result:
        raise AssertionError(f"Agent did not reach approval. Result: {result}")

    print("\n========== GENERATED PIPELINE ==========")
    print(result.get("pipeline_spec"))

    print("\n========== VALIDATION RESULT ==========")
    print(result.get("pipeline_validation"))

    assert (
        result.get("pipeline_validation", {}).get("status") == "PASSED"
    ), "Pipeline validation did not pass."

    print("\n========== APPROVAL REQUIRED ==========")
    print(result["__interrupt__"])

    # Verify execution has not started before approval.
    assert result.get("execution") is None, "Execution occurred before approval!"

    print("\nApproval checkpoint verified.")

    # Explicitly approve execution.
    print("\n========== APPROVING PIPELINE ==========")

    result = agent.invoke(
        Command(resume=True),
        config=config,
    )

    execution = result.get("execution", {})

    print("\n========== EXECUTION RESULT ==========")
    print(execution)

    assert (
        execution.get("status") == "SUCCESS"
    ), f"Pipeline execution failed: {execution}"

    print("\n========== VERIFYING GOLD OUTPUT ==========")

    spark = (
        SparkSession.builder.appName("AI Employee Gold Verification")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        gold_df = spark.read.parquet(execution["gold_path"])

        gold_df.show(truncate=False)

        # Verify the generated output schema.
        required_columns = {
            "department",
            "total_records",
            "average_salary",
        }

        actual_columns = set(gold_df.columns)

        assert required_columns.issubset(actual_columns), (
            f"Missing output columns. Expected {required_columns}, "
            f"received {actual_columns}"
        )

        rows = {
            row["department"]: (
                row["total_records"],
                float(row["average_salary"]),
            )
            for row in gold_df.collect()
        }

        expected = {
            "Engineering": (3, 4500.0),
            "Sales": (2, 3750.0),
        }

        print("\nACTUAL RESULTS:")
        print(rows)

        print("\nEXPECTED RESULTS:")
        print(expected)

        assert rows == expected, f"Expected {expected}, but received {rows}"

        print("\n==========================================")
        print("AI EMPLOYEE PIPELINE TEST PASSED")
        print("==========================================")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
