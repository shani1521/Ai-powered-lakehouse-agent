from pathlib import Path

SUPPORTED_FORMATS = {
    ".csv": "csv",
    ".json": "json",
    ".parquet": "parquet",
}


def detect_file_format(file_path: str) -> str:
    path = Path(file_path)

    if not path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    if not path.is_file():
        raise ValueError(f"Not a file: {file_path}")

    file_format = SUPPORTED_FORMATS.get(path.suffix.lower())

    if file_format is None:
        raise ValueError(f"Unsupported file format: {path.suffix}")

    return file_format
