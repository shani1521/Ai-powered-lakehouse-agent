from pathlib import Path
from tempfile import TemporaryDirectory

from agent.tools.pipeline_executor import validate_input_path


def main():
    print("\n========== INPUT PATH SECURITY TEST ==========")

    with TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)

        # Create two different files with the same filename.
        folder_a = root / "folder_a"
        folder_b = root / "folder_b"

        folder_a.mkdir()
        folder_b.mkdir()

        inspected_file = folder_a / "customers.csv"
        different_file = folder_b / "customers.csv"

        inspected_file.write_text("id,name\n1,Ali\n", encoding="utf-8")
        different_file.write_text("id,name\n2,John\n", encoding="utf-8")

        inspected_path = str(inspected_file.resolve())
        different_path = str(different_file.resolve())

        valid_spec = {"input_file": "customers.csv"}

        # Test 1: Correct inspected file.
        result = validate_input_path(
            inspected_path,
            valid_spec,
            inspected_path,
        )

        assert result is None, f"Valid input was rejected: {result}"
        print("PASSED: Correct inspected file accepted.")

        # Test 2: Different file with the same filename.
        result = validate_input_path(
            different_path,
            valid_spec,
            inspected_path,
        )

        assert result is not None
        print("PASSED: Different file with the same filename rejected.")

        # Test 3: Mismatched filename.
        mismatch_spec = {"input_file": "employees.csv"}

        result = validate_input_path(
            inspected_path,
            mismatch_spec,
            inspected_path,
        )

        assert result is not None
        print("PASSED: Mismatched filename rejected.")

        # Test 4: Directory traversal.
        traversal_spec = {"input_file": "../customers.csv"}

        result = validate_input_path(
            inspected_path,
            traversal_spec,
            inspected_path,
        )

        assert result is not None
        print("PASSED: Directory traversal rejected.")

        # Test 5: Absolute filename in specification.
        absolute_spec = {"input_file": "/tmp/customers.csv"}

        result = validate_input_path(
            inspected_path,
            absolute_spec,
            inspected_path,
        )

        assert result is not None
        print("PASSED: Absolute filename rejected.")

        # Test 6: Missing inspected path.
        result = validate_input_path(
            inspected_path,
            valid_spec,
            None,
        )

        assert result is not None
        print("PASSED: Missing inspected path rejected.")

        # Test 7: Missing execution file.
        missing_path = str(root / "missing.csv")

        result = validate_input_path(
            missing_path,
            valid_spec,
            inspected_path,
        )

        assert result is not None
        print("PASSED: Missing execution file rejected.")

    print("\nALL INPUT PATH SECURITY TESTS PASSED")


if __name__ == "__main__":
    main()
