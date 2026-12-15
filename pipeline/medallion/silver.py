from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_silver(df: DataFrame) -> DataFrame:
    """
    Clean and transform Bronze data for the Silver layer.
    """

    # Remove completely duplicated rows
    df = df.dropDuplicates()

    # Remove rows with null customer IDs
    df = df.filter(F.col("customer_id").isNotNull())

    # Clean string columns
    df = df.withColumn("name", F.trim(F.col("name")))
    df = df.withColumn("country", F.trim(F.col("country")))

    # Standardize country names
    df = df.withColumn("country", F.initcap(F.col("country")))

    # Remove invalid ages
    df = df.filter((F.col("age") >= 0) & (F.col("age") <= 120))

    return df


def write_silver(df: DataFrame, output_path: str) -> str:
    """
    Save cleaned data to the Silver layer.
    """

    df.write.mode("overwrite").parquet(output_path)

    print(f"Silver data successfully saved to: {output_path}")

    return output_path
