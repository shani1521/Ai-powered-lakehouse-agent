from agent.tools.pipeline_validator import validate_pipeline_spec

VALID_SPEC = {
    "pipeline_name": "customer_pipeline",
    "input_file": "customers.csv",
    "source_format": "csv",
    "layers": {
        "bronze": {"operations": ["read_csv", "write_bronze"]},
        "silver": {
            "operations": [
                "remove_duplicates",
                "remove_null_customer_id",
                "trim_strings",
                "standardize_country",
                "validate_age",
                "write_silver",
            ]
        },
        "gold": {"operations": ["aggregate_by_country", "write_gold"]},
    },
}


def check_invalid_spec(name, specification):
    print(f"\nTEST: {name}")

    result = validate_pipeline_spec(specification)

    print(result)

    if result["status"] == "FAILED":
        print("PASSED: Invalid specification rejected.")
    else:
        print("FAILED: Invalid specification was accepted.")

    assert result["status"] == "FAILED"


def main():
    print("\n========== VALIDATOR EDGE CASE TESTS ==========")

    # Test 1: Specification is not a dictionary
    check_invalid_spec("Non-dictionary specification", [])

    # Test 2: Bronze configuration is not a dictionary
    spec = VALID_SPEC.copy()
    spec["layers"] = VALID_SPEC["layers"].copy()
    spec["layers"]["bronze"] = []
    check_invalid_spec("Invalid Bronze configuration", spec)

    # Test 3: Silver configuration is not a dictionary
    spec = VALID_SPEC.copy()
    spec["layers"] = VALID_SPEC["layers"].copy()
    spec["layers"]["silver"] = []
    check_invalid_spec("Invalid Silver configuration", spec)

    # Test 4: Gold configuration is not a dictionary
    spec = VALID_SPEC.copy()
    spec["layers"] = VALID_SPEC["layers"].copy()
    spec["layers"]["gold"] = []
    check_invalid_spec("Invalid Gold configuration", spec)

    # Test 5: Unsupported layer
    spec = VALID_SPEC.copy()
    spec["layers"] = VALID_SPEC["layers"].copy()
    spec["layers"]["platinum"] = {"operations": ["write_gold"]}
    check_invalid_spec("Unsupported layer", spec)

    print("\nALL EDGE CASE TESTS PASSED")


if __name__ == "__main__":
    main()
