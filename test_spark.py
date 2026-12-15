from pyspark.sql import SparkSession

# Create Spark session
spark = (
    SparkSession.builder.appName("LakehouseAgent")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

# Sample data
data = [
    (1, "Usman", 500),
    (2, "Ahmed", 600),
    (3, "Ali", 700),
]

columns = ["customer_id", "name", "premium"]

# Create DataFrame
df = spark.createDataFrame(data, columns)

# Display data
df.show()

# Print schema
df.printSchema()

print("Spark version:", spark.version)

spark.stop()
