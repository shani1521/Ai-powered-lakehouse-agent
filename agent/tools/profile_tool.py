from pathlib import Path

from ingestion.reader import read_file
from profiling.profiler import profile_dataframe


def profile_dataset(spark, file_path: str) -> dict:
    """
    Read a dataset and return its profiling information.
    """

    path = Path(file_path)

    if not path.exists():
        return {"status": "FAILED", "message": f"File not found: {file_path}"}

    try:
        df = read_file(spark, str(path))
        profile = profile_dataframe(df)

        return {"status": "SUCCESS", "file_name": path.name, "profile": profile}

    except Exception as error:
        return {"status": "FAILED", "message": str(error)}
