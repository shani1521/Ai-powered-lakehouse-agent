from pyspark.sql import SparkSession

from agent.tools.profile_tool import profile_dataset

spark = (
    SparkSession.builder.appName("AgentProfileToolTest")
    .master("local[2]")
    .getOrCreate()
)

try:
    result = profile_dataset(spark, "data/input/customers.csv")

    print("\n========== AGENT PROFILING TOOL ==========")

    for key, value in result.items():
        print(f"\n{key}: {value}")

finally:
    spark.stop()
