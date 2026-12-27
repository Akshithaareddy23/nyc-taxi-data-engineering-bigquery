
import os
import sys

# Configure Python executable for Spark workers
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

# Create Spark session
spark = (
    SparkSession.builder
    .appName("GCP Data Engineering Project")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

print("Spark Application Started!")
print("Spark Version:", spark.version)
print("Python Executable:", sys.executable)

# Create sample data
data = [
    (1, "Akash", 500),
    (2, "Rahul", 700),
    (3, "Priya", 900)
]

columns = ["id", "name", "amount"]

# Create Spark DataFrame
df = spark.createDataFrame(data, columns)

# Display DataFrame
df.show()

spark.stop()
