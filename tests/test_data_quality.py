from pyspark.sql import SparkSession
from ingestion.reader import read_file
from data_quality.validator import validate_dataframe

spark = SparkSession.builder.appName("DataQualityTest").master("local[2]").getOrCreate()

df = read_file(spark, "data/input/customers.csv")

report = validate_dataframe(df)

print("\n========== DATA QUALITY REPORT ==========")

print("Total rows:", report["total_rows"])
print("Null counts:", report["null_counts"])
print("Duplicate rows:", report["duplicate_rows"])
print("Validation status:", report["status"])

spark.stop()
