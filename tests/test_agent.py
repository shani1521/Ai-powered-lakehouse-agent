from agent.graph import build_agent


def main():
    agent = build_agent()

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

    config = {"configurable": {"thread_id": "lakehouse-agent-test"}}

    print("\n========== LAKEHOUSE AI AGENT ==========")
    print("\nStarting automated workflow...\n")

    result = agent.invoke(request, config=config)

    print("\n========== WORKFLOW RESULTS ==========")

    if result.get("error"):
        print("\nWORKFLOW FAILED:")
        print(result["error"])
        return

    print("\n1. DATASET INSPECTION")
    print(result.get("inspection"))

    print("\n2. DATASET PROFILING")
    print(result.get("profiling"))

    print("\n3. DATA QUALITY")
    print(result.get("quality"))

    print("\n4. AI GENERATED PIPELINE PLAN")
    print(result.get("plan"))

    print("\n5. GENERATED PIPELINE SPECIFICATION")
    print(result.get("pipeline_spec"))

    print("\n6. PIPELINE VALIDATION")
    print(result.get("pipeline_validation"))

    print("\n7. APPROVAL STATUS")

    if result.get("__interrupt__"):
        print("APPROVAL REQUIRED")
        print(result["__interrupt__"])
        print("\nPipeline execution has NOT started.")
    else:
        print("No approval interruption detected.")
        print("Check the graph's approval routing.")


if __name__ == "__main__":
    main()
