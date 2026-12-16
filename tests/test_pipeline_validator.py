from copy import deepcopy

from agent.tools.pipeline_validator import validate_pipeline_spec

valid_spec = {
    "pipeline_name": "customer_pipeline",
    "input_file": "customers.csv",
    "source_format": "csv",
    "layers": {
        "bronze": {"operations": ["read_csv", "write_bronze"]},
        "silver": {
            "operations": [
                "remove_duplicates",
                "trim_strings",
                "standardize_country",
                "write_silver",
            ]
        },
        "gold": {"operations": ["aggregate_by_country", "write_gold"]},
    },
}


def run_test(name, specification, expected_status):
    result = validate_pipeline_spec(specification)
    print(f"\n{name}")
    print(result)
    assert (
        result["status"] == expected_status
    ), f"{name} failed: expected {expected_status}, got {result}"
    print(f"{name} PASSED")


def main():
    print("\n========== PIPELINE VALIDATOR TESTS ==========")

    # Test 1: Existing valid pipeline
    run_test("TEST 1: Valid pipeline", valid_spec, "PASSED")

    # Test 2: Unsupported operation
    invalid_spec = deepcopy(valid_spec)
    invalid_spec["layers"]["silver"]["operations"] = ["delete_database"]
    run_test("TEST 2: Unsupported operation", invalid_spec, "FAILED")

    # Test 3: Operation in wrong layer
    invalid_spec = deepcopy(valid_spec)
    invalid_spec["layers"]["bronze"]["operations"] = [
        "aggregate_by_country",
        "write_bronze",
    ]
    run_test("TEST 3: Operation in wrong layer", invalid_spec, "FAILED")

    # Test 4: Missing Bronze writer
    invalid_spec = deepcopy(valid_spec)
    invalid_spec["layers"]["bronze"]["operations"] = ["read_csv"]
    run_test("TEST 4: Missing Bronze writer", invalid_spec, "FAILED")

    # Test 5: Valid data quality configuration
    quality_spec = deepcopy(valid_spec)
    quality_spec["data_quality"] = {
        "required_columns": ["customer_id", "name"],
        "numeric_ranges": {"age": {"minimum": 18, "maximum": 100}},
        "max_rejected_percentage": 10,
    }
    run_test("TEST 5: Valid data quality configuration", quality_spec, "PASSED")

    # Test 6: Invalid rejection threshold
    quality_spec = deepcopy(valid_spec)
    quality_spec["data_quality"] = {"max_rejected_percentage": 150}
    run_test("TEST 6: Invalid rejection threshold", quality_spec, "FAILED")

    # Test 7: Invalid numeric range
    quality_spec = deepcopy(valid_spec)
    quality_spec["data_quality"] = {
        "numeric_ranges": {"age": {"minimum": 100, "maximum": 18}}
    }
    run_test("TEST 7: Invalid numeric range", quality_spec, "FAILED")

    # Test 8: Invalid required columns
    quality_spec = deepcopy(valid_spec)
    quality_spec["data_quality"] = {"required_columns": ["customer_id", ""]}
    run_test("TEST 8: Invalid required columns", quality_spec, "FAILED")

    # Test 9: Unsupported quality setting
    quality_spec = deepcopy(valid_spec)
    quality_spec["data_quality"] = {"unknown_setting": True}
    run_test("TEST 9: Unsupported quality setting", quality_spec, "FAILED")

    print("\nALL 9 PIPELINE VALIDATOR TESTS PASSED")


if __name__ == "__main__":
    main()
