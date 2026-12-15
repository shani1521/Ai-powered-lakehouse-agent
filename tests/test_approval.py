from langgraph.types import Command

from agent.graph import build_agent


def main():

    agent = build_agent()

    config = {"configurable": {"thread_id": "customer-pipeline-test"}}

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

    print("\n========== APPROVAL WORKFLOW TEST ==========")

    print("\nStarting agent...")

    result = agent.invoke(request, config=config)

    if "__interrupt__" not in result:
        print("\nFAILED: Agent did not reach approval interrupt.")
        return

    print("\nPASSED: Agent reached approval interrupt.")
    print("\n========== APPROVAL REQUIRED ==========")
    print(result["__interrupt__"])

    if result.get("execution"):
        print("\nFAILED: Execution happened before approval.")
        return

    print("\nPASSED: No execution before approval.")

    print("\n========== PROVIDING APPROVAL ==========")

    result = agent.invoke(Command(resume=True), config=config)

    execution = result.get("execution", {})
    report = result.get("final_report", {})

    print("\n========== EXECUTION RESULT ==========")
    print(execution)

    print("\n========== FINAL REPORT ==========")
    print(report)

    if execution.get("status") == "SUCCESS":
        print("\nPASSED: Pipeline execution successful.")
    elif execution.get("status") == "FAILED":
        print("\nFAILED: Pipeline execution failed.")
        return
    else:
        print(f"\nFAILED: Unexpected execution status: {execution.get('status')}")
        return

    if report.get("status") == "SUCCESS":
        print("\nPASSED: Final report generated successfully.")
    else:
        print("\nFAILED: Final report missing or incorrect.")
        return

    print("\nALL APPROVAL WORKFLOW CHECKS PASSED")


if __name__ == "__main__":
    main()
