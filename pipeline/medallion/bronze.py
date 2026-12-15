from pathlib import Path
from pyspark.sql import DataFrame


def write_bronze(df: DataFrame, output_path: str) -> str:
    """
    Save raw ingested data to the Bronze layer.
    """

    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    df.write.mode("overwrite").parquet(output_path)

    print(f"Bronze data successfully saved to: {output_path}")

    return output_path
