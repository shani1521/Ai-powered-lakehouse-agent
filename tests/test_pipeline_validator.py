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


print("\n========== PIPELINE VALIDATOR TEST ==========")

# Test 1
print("\nTEST 1: Valid pipeline")
result = validate_pipeline_spec(valid_spec)
print(result)
assert result["status"] == "PASSED"
print("TEST 1 PASSED")

# Test 2
print("\nTEST 2: Unsupported operation")
invalid_spec = {
    **valid_spec,
    "layers": {**valid_spec["layers"], "silver": {"operations": ["delete_database"]}},
}
result = validate_pipeline_spec(invalid_spec)
print(result)
assert result["status"] == "FAILED"
print("TEST 2 PASSED")

# Test 3
print("\nTEST 3: Operation in wrong layer")
invalid_spec = {
    **valid_spec,
    "layers": {
        **valid_spec["layers"],
        "bronze": {"operations": ["aggregate_by_country", "write_bronze"]},
    },
}
result = validate_pipeline_spec(invalid_spec)
print(result)
assert result["status"] == "FAILED"
print("TEST 3 PASSED")

# Test 4
print("\nTEST 4: Missing Bronze writer")
invalid_spec = {
    **valid_spec,
    "layers": {**valid_spec["layers"], "bronze": {"operations": ["read_csv"]}},
}
result = validate_pipeline_spec(invalid_spec)
print(result)
assert result["status"] == "FAILED"
print("TEST 4 PASSED")

print("\nALL VALIDATOR TESTS PASSED")
