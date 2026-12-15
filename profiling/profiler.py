from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def profile_dataframe(df: DataFrame) -> dict:
    """
    Generate a basic data profile for a Spark DataFrame.
    """

    row_count = df.count()

    column_profiles = {}

    for field in df.schema.fields:
        column_name = field.name

        null_count = df.filter(F.col(column_name).isNull()).count()

        distinct_count = df.select(F.countDistinct(F.col(column_name))).first()[0]

        column_profiles[column_name] = {
            "data_type": field.dataType.simpleString(),
            "null_count": null_count,
            "distinct_count": distinct_count,
        }

    return {
        "row_count": row_count,
        "column_count": len(df.columns),
        "columns": column_profiles,
    }
