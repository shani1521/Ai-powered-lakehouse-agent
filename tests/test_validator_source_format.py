from copy import deepcopy
from tests.test_validator_edge_cases import VALID_SPEC
from agent.tools.pipeline_validator import validate_pipeline_spec


def main():
    print("\n========== SOURCE FORMAT VALIDATION TEST ==========")

    test_values = [[], {}, 123, "xml"]

    for value in test_values:
        specification = deepcopy(VALID_SPEC)
        specification["source_format"] = value

        result = validate_pipeline_spec(specification)

        print(f"\nSource format: {value!r}")
        print(result)

        assert result["status"] == "FAILED"

    print("\nALL SOURCE FORMAT TESTS PASSED")


if __name__ == "__main__":
    main()
