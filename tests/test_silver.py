from pyspark.sql import SparkSession

from pipeline.medallion.silver import transform_silver, write_silver

spark = SparkSession.builder.appName("SilverLayerTest").master("local[2]").getOrCreate()

# Read Bronze data
bronze_df = spark.read.parquet("data/output/bronze/customers")

# Transform Bronze into Silver
silver_df = transform_silver(bronze_df)

# Save Silver data
output_path = "data/output/silver/customer"

write_silver(silver_df, output_path)

# Read Silver data back
result = spark.read.parquet(output_path)

print("\n========== SILVER LAYER TEST ==========")
result.show()
print("Total Silver rows:", result.count())

spark.stop()
