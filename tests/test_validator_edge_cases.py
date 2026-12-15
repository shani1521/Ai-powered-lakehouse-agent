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


def test_case(name, specification):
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
    test_case("Non-dictionary specification", [])

    # Test 2: Bronze configuration is not a dictionary
    spec = VALID_SPEC.copy()
    spec["layers"] = VALID_SPEC["layers"].copy()
    spec["layers"]["bronze"] = []
    test_case("Invalid Bronze configuration", spec)

    # Test 3: Silver configuration is not a dictionary
    spec = VALID_SPEC.copy()
    spec["layers"] = VALID_SPEC["layers"].copy()
    spec["layers"]["silver"] = []
    test_case("Invalid Silver configuration", spec)

    # Test 4: Gold configuration is not a dictionary
    spec = VALID_SPEC.copy()
    spec["layers"] = VALID_SPEC["layers"].copy()
    spec["layers"]["gold"] = []
    test_case("Invalid Gold configuration", spec)

    # Test 5: Unsupported layer
    spec = VALID_SPEC.copy()
    spec["layers"] = VALID_SPEC["layers"].copy()
    spec["layers"]["platinum"] = {"operations": ["write_gold"]}
    test_case("Unsupported layer", spec)

    print("\nALL EDGE CASE TESTS PASSED")


if __name__ == "__main__":
    main()
