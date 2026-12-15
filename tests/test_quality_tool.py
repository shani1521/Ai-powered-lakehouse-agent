from pyspark.sql import SparkSession

from agent.tools.quality_tool import validate_dataset

spark = (
    SparkSession.builder.appName("AgentQualityToolTest")
    .master("local[2]")
    .getOrCreate()
)

try:
    result = validate_dataset(spark, "data/input/customers.csv")

    print("\n========== AGENT DATA QUALITY TOOL ==========")

    for key, value in result.items():
        print(f"\n{key}: {value}")

finally:
    spark.stop()
