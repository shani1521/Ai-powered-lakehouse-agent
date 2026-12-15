from pyspark.sql import SparkSession, DataFrame

from ingestion.detector import detect_file_format


def read_file(spark: SparkSession, file_path: str) -> DataFrame:
    """
    Read a supported file into a Spark DataFrame.
    """

    file_format = detect_file_format(file_path)

    if file_format == "csv":
        return (
            spark.read.option("header", True).option("inferSchema", True).csv(file_path)
        )

    if file_format == "json":
        return spark.read.json(file_path)

    if file_format == "parquet":
        return spark.read.parquet(file_path)

    raise ValueError(f"Unsupported format: {file_format}")
