from pyspark.sql import SparkSession
from ingestion.reader import read_file
from pipeline.medallion.bronze import write_bronze

spark = SparkSession.builder.appName("BronzeLayerTest").master("local[2]").getOrCreate()

# Read source data
df = read_file(spark, "data/input/customers.csv")

# Write to Bronze
output_path = "data/output/bronze/customers"

write_bronze(df, output_path)

# Read Bronze data back
bronze_df = spark.read.parquet(output_path)

print("\n========== BRONZE LAYER TEST ==========")
bronze_df.show()
print("Total Bronze rows:", bronze_df.count())

spark.stop()
