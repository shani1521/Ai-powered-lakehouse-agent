from copy import deepcopy

from agent.tools.pipeline_validator import validate_pipeline_spec

BASE_SPEC = {
    "pipeline_name": "generic_employee_pipeline",
    "input_file": "employees.csv",
    "source_format": "csv",
    "layers": {
        "bronze": {"operations": ["read_csv", "write_bronze"]},
        "silver": {
            "operations": [
                {"name": "remove_duplicates"},
                {"name": "remove_nulls", "parameters": {"columns": ["department"]}},
                {"name": "trim_string_columns"},
                {
                    "name": "standardize_categorical_column",
                    "parameters": {"column": "department"},
                },
                {
                    "name": "validate_numeric_range",
                    "parameters": {"column": "age", "minimum": 0, "maximum": 120},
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
                            "average_salary": {"column": "salary", "function": "avg"},
                        },
                    },
                },
                "write_gold",
            ]
        },
    },
}


def run_test(test_name, specification, expected_status):
    print(f"\nTEST: {test_name}")

    result = validate_pipeline_spec(specification)

    print(result)

    assert (
        result["status"] == expected_status
    ), f"Expected {expected_status}, got {result['status']}"

    print(f"PASSED: {test_name}")


def main():
    print("\n========== GENERIC PIPELINE VALIDATOR TESTS ==========")

    # Test 1: Valid generic pipeline
    run_test("Valid parameterized pipeline", deepcopy(BASE_SPEC), "PASSED")

    # Test 2: Missing columns parameter
    spec = deepcopy(BASE_SPEC)
    spec["layers"]["silver"]["operations"][1]["parameters"] = {}

    run_test("Missing remove_nulls columns", spec, "FAILED")

    # Test 3: Invalid numeric range
    spec = deepcopy(BASE_SPEC)
    spec["layers"]["silver"]["operations"][4]["parameters"] = {
        "column": "age",
        "minimum": 120,
        "maximum": 0,
    }

    run_test("Invalid numeric range", spec, "FAILED")

    # Test 4: Unsupported generic operation
    spec = deepcopy(BASE_SPEC)
    spec["layers"]["silver"]["operations"][0] = {
        "name": "delete_database",
        "parameters": {},
    }

    run_test("Unsupported generic Silver operation", spec, "FAILED")

    # Test 5: Invalid aggregation function
    spec = deepcopy(BASE_SPEC)
    spec["layers"]["gold"]["operations"][0]["parameters"]["aggregations"][
        "average_salary"
    ]["function"] = "median"

    run_test("Unsupported aggregation function", spec, "FAILED")

    # Test 6: Boolean used as numeric minimum
    spec = deepcopy(BASE_SPEC)
    spec["layers"]["silver"]["operations"][4]["parameters"]["minimum"] = True

    run_test("Boolean rejected as numeric minimum", spec, "FAILED")

    # Test 7: Missing Gold grouping columns
    spec = deepcopy(BASE_SPEC)
    spec["layers"]["gold"]["operations"][0]["parameters"]["group_by_columns"] = []

    run_test("Empty Gold grouping columns", spec, "FAILED")

    print("\nALL GENERIC VALIDATOR TESTS PASSED")


if __name__ == "__main__":
    main()
