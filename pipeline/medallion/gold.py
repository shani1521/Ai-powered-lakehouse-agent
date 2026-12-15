from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def create_gold(df: DataFrame) -> DataFrame:
    """
    Create analytics-ready customer summaries.
    """

    gold_df = (
        df.groupBy("country")
        .agg(
            F.count("customer_id").alias("total_customers"),
            F.sum("age").alias("total_age"),
            F.round(F.avg("age"), 2).alias("average_age"),
            F.min("age").alias("minimum_age"),
            F.max("age").alias("maximum_age"),
        )
        .orderBy("country")
    )

    return gold_df


def write_gold(df: DataFrame, output_path: str) -> str:
    """
    Save analytics-ready data to the Gold layer.
    """

    df.write.mode("overwrite").parquet(output_path)

    print(f"Gold data successfully saved to: {output_path}")

    return output_path
