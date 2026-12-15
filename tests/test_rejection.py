from langgraph.types import Command
from agent.graph import build_agent


def main():
    agent = build_agent()

    config = {"configurable": {"thread_id": "customer-pipeline-rejection-test"}}

    request = {
        "user_request": """
        Build a data pipeline for customers.csv.

        Requirements:
        - Customer data ingestion
        - Missing value checks
        - Duplicate removal
        - Country standardization
        - Customer statistics by country
        """,
        "file_path": "data/input/customers.csv",
    }

    print("\n========== APPROVAL REJECTION TEST ==========")

    print("\nStarting agent...")
    result = agent.invoke(request, config=config)

    print("\nAgent paused for approval.")

    print("\n========== REJECTING EXECUTION ==========")

    result = agent.invoke(Command(resume=False), config=config)

    execution = result.get("execution")

    print("\n========== FINAL RESULT ==========")
    print("Approval:", result.get("approval"))
    print("Execution:", execution)

    if result.get("approval") is False and (
        execution is None or execution.get("status") != "SUCCESS"
    ):
        print("\nTEST PASSED: Rejected pipeline was not executed.")
    else:
        print("\nTEST FAILED: Check the approval rejection logic.")


if __name__ == "__main__":
    main()
