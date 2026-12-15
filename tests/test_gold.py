from pyspark.sql import SparkSession

from pipeline.medallion.gold import create_gold, write_gold

spark = SparkSession.builder.appName("GoldLayerTest").master("local[2]").getOrCreate()

# Read Silver data
silver_df = spark.read.parquet("data/output/silver/customer")

# Create Gold aggregation
gold_df = create_gold(silver_df)

# Save Gold data
output_path = "data/output/gold/customer_summary"

write_gold(gold_df, output_path)

# Read Gold data back
result = spark.read.parquet(output_path)

print("\n========== GOLD LAYER TEST ==========")
result.show()

print("Total Gold rows:", result.count())

spark.stop()
