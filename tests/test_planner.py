from agent.nodes.planner import planner_node


def main():
    state = {
        "user_request": """
        Build a data pipeline for customers.csv.

        Requirements:
        - Customer data ingestion
        - Missing value checks
        - Duplicate removal
        - Country standardization
        - Customer statistics by country
        """,
        "inspection": {
            "status": "SUCCESS",
            "file_name": "customers.csv",
            "file_path": "data/input/customers.csv",
            "file_format": "csv",
        },
        "profiling": {
            "status": "SUCCESS",
            "profile": {
                "row_count": 5,
                "column_count": 4,
                "columns": {
                    "customer_id": {
                        "data_type": "int",
                        "null_count": 0,
                        "distinct_count": 5,
                    },
                    "name": {
                        "data_type": "string",
                        "null_count": 0,
                        "distinct_count": 5,
                    },
                    "age": {
                        "data_type": "int",
                        "null_count": 0,
                        "distinct_count": 5,
                    },
                    "country": {
                        "data_type": "string",
                        "null_count": 0,
                        "distinct_count": 3,
                    },
                },
            },
        },
        "quality": {
            "status": "SUCCESS",
            "quality_report": {
                "total_rows": 5,
                "null_counts": {
                    "customer_id": 0,
                    "name": 0,
                    "age": 0,
                    "country": 0,
                },
                "duplicate_rows": 0,
                "status": "PASSED",
            },
        },
        "pipeline_spec": {
            "pipeline_name": "customers_pipeline",
            "input_file": "customers.csv",
            "source_format": "csv",
            "layers": {
                "bronze": {
                    "operations": [
                        "read_csv",
                        "write_bronze",
                    ],
                },
                "silver": {
                    "operations": [
                        {"name": "remove_duplicates"},
                        {
                            "name": "standardize_categorical_column",
                            "parameters": {
                                "column": "country",
                            },
                        },
                        "write_silver",
                    ],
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
                                    },
                                    "total_age": {
                                        "column": "age",
                                        "function": "sum",
                                    },
                                    "average_age": {
                                        "column": "age",
                                        "function": "avg",
                                    },
                                    "minimum_age": {
                                        "column": "age",
                                        "function": "min",
                                    },
                                    "maximum_age": {
                                        "column": "age",
                                        "function": "max",
                                    },
                                },
                            },
                        },
                        "write_gold",
                    ],
                },
            },
        },
    }

    result = planner_node(state)

    print("\n========== PLANNER TEST ==========")

    if result.get("error"):
        print("TEST FAILED:", result["error"])
        return

    plan = result.get("plan", "")

    print(plan)

    required_sections = [
        "DATASET SUMMARY",
        "DATA QUALITY",
        "USER REQUIREMENTS",
        "ACTUAL MEDALLION PIPELINE",
        "BRONZE OPERATIONS",
        "SILVER OPERATIONS",
        "GOLD OPERATIONS",
        "MISSING INFORMATION",
        "EXECUTION STATUS",
        "NOT EXECUTED",
    ]

    missing_sections = [section for section in required_sections if section not in plan]

    if missing_sections:
        print("\nTEST FAILED. Missing sections:", missing_sections)
        return

    if (
        "Standardize capitalization and trim whitespace in the 'country' column."
        not in plan
    ):
        print("\nTEST FAILED. Country standardization description is missing.")
        return

    if "Group records by: country." not in plan:
        print("\nTEST FAILED. Gold grouping description is missing.")
        return

    if "Count 'customer_id' -> 'total_customers'." not in plan:
        print("\nTEST FAILED. Customer count description is missing.")
        return

    print("\nPLANNER TEST PASSED")


if __name__ == "__main__":
    main()
