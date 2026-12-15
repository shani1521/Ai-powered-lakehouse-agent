from agent.nodes.generator import generator_node


def main():

    state = {
        "user_request": """
        Build a data pipeline for customers.csv.
        Requirements:
        - Remove duplicates
        - Trim names and countries
        - Standardize countries
        - Calculate customer statistics by country
        """,
        "inspection": {
            "status": "SUCCESS",
            "file_name": "customers.csv",
            "file_format": "csv",
        },
        "profiling": {
            "status": "SUCCESS",
            "profile": {
                "row_count": 5,
                "column_count": 4,
                "columns": {
                    "customer_id": {"data_type": "int"},
                    "name": {"data_type": "string"},
                    "age": {"data_type": "int"},
                    "country": {"data_type": "string"},
                },
            },
        },
        "quality": {
            "status": "SUCCESS",
            "quality_report": {
                "total_rows": 5,
                "duplicate_rows": 0,
                "status": "PASSED",
            },
        },
    }

    result = generator_node(state)

    print("\n========== GENERATED PIPELINE SPECIFICATION ==========")

    print(result.get("pipeline_spec"))

    if result.get("error"):
        print("\nGENERATION FAILED:")
        print(result["error"])


if __name__ == "__main__":
    main()
