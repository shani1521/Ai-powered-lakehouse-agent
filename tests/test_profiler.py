from pyspark.sql import SparkSession

from ingestion.reader import read_file
from profiling.profiler import profile_dataframe

spark = (
    SparkSession.builder.appName("DataProfilingTest").master("local[2]").getOrCreate()
)

# Load sample data
df = read_file(spark, "data/input/customers.csv")

# Generate profile
profile = profile_dataframe(df)

# Display results
print("\n========== DATA PROFILE ==========")

print("Total rows:", profile["row_count"])
print("Total columns:", profile["column_count"])

for column, details in profile["columns"].items():
    print(f"\nColumn: {column}")
    print("Data type:", details["data_type"])
    print("Null values:", details["null_count"])
    print("Distinct values:", details["distinct_count"])

spark.stop()
