from pyspark.sql import SparkSession
from ingestion.reader import read_file

spark = (
    SparkSession.builder.appName("LakehouseAgentIngestionTest")
    .master("local[2]")
    .getOrCreate()
)

file_path = "data/input/customers.csv"

df = read_file(spark, file_path)

print("\nDetected and loaded data:")
df.show()

print("\nSchema:")
df.printSchema()

print("\nTotal rows:", df.count())

spark.stop()
