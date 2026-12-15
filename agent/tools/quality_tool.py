from pathlib import Path

from ingestion.reader import read_file
from data_quality.validator import validate_dataframe


def validate_dataset(spark, file_path: str) -> dict:
    """
    Read a dataset and return its data quality report.
    """

    path = Path(file_path)

    if not path.exists():
        return {"status": "FAILED", "message": f"File not found: {file_path}"}

    try:
        df = read_file(spark, str(path))
        report = validate_dataframe(df)

        return {"status": "SUCCESS", "file_name": path.name, "quality_report": report}

    except Exception as error:
        return {"status": "FAILED", "message": str(error)}
