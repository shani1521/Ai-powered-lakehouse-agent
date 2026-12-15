from pathlib import Path

from ingestion.detector import detect_file_format

PROJECT_ROOT = Path(__file__).resolve().parents[2]
INPUT_DIRECTORY = (PROJECT_ROOT / "data" / "input").resolve()


def inspect_dataset(file_path: str) -> dict:
    """
    Inspect a dataset inside data/input.

    Returns information about its existence, format and size.
    """

    path = Path(file_path).expanduser()

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    path = path.resolve()

    # Prevent access to files outside the project's input directory.
    try:
        path.relative_to(INPUT_DIRECTORY)
    except ValueError:
        raise ValueError("Dataset must be inside the data/input directory.")

    if not path.exists():
        return {
            "status": "NOT_FOUND",
            "file_name": path.name,
            "message": "Dataset does not exist.",
        }

    if not path.is_file():
        return {
            "status": "INVALID",
            "file_name": path.name,
            "message": "The provided path is not a file.",
        }

    try:
        file_format = detect_file_format(str(path))
    except ValueError:
        return {
            "status": "UNSUPPORTED_FORMAT",
            "file_name": path.name,
            "message": "This file format is not supported.",
        }

    return {
        "status": "SUCCESS",
        "file_name": path.name,
        "file_path": str(path),
        "file_format": file_format,
        "size_bytes": path.stat().st_size,
        "message": "Dataset successfully inspected.",
    }
