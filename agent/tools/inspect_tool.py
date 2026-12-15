import hashlib
from pathlib import Path

from ingestion.detector import detect_file_format


def calculate_file_hash(file_path: str) -> str:
    """
    Calculate the SHA-256 fingerprint of a file.
    Reads the file in chunks to avoid loading large datasets into memory.
    """

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def inspect_dataset(file_path: str) -> dict:
    """
    Inspect a dataset and record its SHA-256 fingerprint.
    """

    path = Path(file_path)

    if not path.exists():
        return {
            "status": "FAILED",
            "message": f"File not found: {file_path}",
        }

    if not path.is_file():
        return {
            "status": "FAILED",
            "message": f"Path is not a file: {file_path}",
        }

    try:
        resolved_path = str(path.resolve(strict=True))

        file_format = detect_file_format(resolved_path)

        file_hash = calculate_file_hash(resolved_path)

        return {
            "status": "SUCCESS",
            "file_name": path.name,
            "file_path": resolved_path,
            "file_format": file_format,
            "size_bytes": path.stat().st_size,
            "sha256": file_hash,
            "message": "Dataset successfully inspected.",
        }

    except Exception as error:
        return {
            "status": "FAILED",
            "message": str(error),
        }
