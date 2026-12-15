from agent.nodes.validation import check_requirement_coverage


def make_state():
    return {
        "profiling": {
            "profile": {
                "columns": {
                    "customer_id": {"data_type": "int"},
                    "name": {"data_type": "string"},
                    "age": {"data_type": "int"},
                    "country": {"data_type": "string"},
                }
            }
        },
        "quality": {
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
            }
        },
    }


def make_spec():
    return {
        "layers": {
            "bronze": {"operations": ["read_csv", "write_bronze"]},
            "silver": {
                "operations": [
                    {"name": "remove_duplicates"},
                    {"name": "trim_string_columns"},
                    {
                        "name": "standardize_categorical_column",
                        "parameters": {"column": "country"},
                    },
                    "write_silver",
                ]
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
                                }
                            },
                        },
                    },
                    "write_gold",
                ]
            },
        }
    }


def run_test(name, request, expected_pass):
    errors = check_requirement_coverage(
        user_request=request,
        specification=make_spec(),
        state=make_state(),
    )

    passed = len(errors) == 0

    print(f"\n{name}")
    print("Errors:", errors)

    assert (
        passed == expected_pass
    ), f"{name} failed. Expected pass={expected_pass}, got {passed}"

    print("TEST PASSED")


def main():
    run_test(
        "TEST 1: Duplicate removal",
        "Remove duplicates from customers.",
        True,
    )

    run_test(
        "TEST 2: Country standardization",
        "Standardize countries.",
        True,
    )

    run_test(
        "TEST 3: Missing average age aggregation",
        "Calculate average age by country.",
        False,
    )

    run_test(
        "TEST 4: Missing sum aggregation",
        "Calculate sum of age by country.",
        False,
    )

    run_test(
        "TEST 5: Missing minimum aggregation",
        "Calculate minimum age by country.",
        False,
    )

    run_test(
        "TEST 6: Missing maximum aggregation",
        "Calculate maximum age by country.",
        False,
    )

    run_test(
        "TEST 7: Missing-value checks",
        "Perform missing value checks.",
        True,
    )

    print("\nALL REQUIREMENT COVERAGE TESTS PASSED")


if __name__ == "__main__":
    main()
