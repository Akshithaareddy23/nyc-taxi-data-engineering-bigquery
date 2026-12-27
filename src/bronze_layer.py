
import os
import sys

# Use the same Python interpreter for Spark driver and workers
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

# Create Spark session
spark = (
    SparkSession.builder
    .appName("NYC Taxi Bronze Layer")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

print("Spark started successfully!")

try:
    # Define source file paths
    trips_path = "data/raw/yellow_tripdata_2025-01.parquet"
    zones_path = "data/raw/taxi_zone_lookup.csv"

    # Define Bronze output paths
    bronze_trips_path = "data/bronze/yellow_trips"
    bronze_zones_path = "data/bronze/taxi_zones"

    # Read raw taxi trip data
    print("\nReading raw taxi trip data...")
    trips_df = spark.read.parquet(trips_path)

    # Read raw taxi zone lookup data
    print("Reading raw taxi zone lookup data...")
    zones_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(zones_path)
    )

    # Write trips to Bronze in Parquet format
    print("\nWriting taxi trips to Bronze...")
    trips_df.write \
        .mode("overwrite") \
        .parquet(bronze_trips_path)

    print("Taxi trips written successfully!")

    # Write zone lookup to Bronze in Parquet format
    print("\nWriting taxi zones to Bronze...")
    zones_df.write \
        .mode("overwrite") \
        .parquet(bronze_zones_path)

    print("Taxi zones written successfully!")

    # Verify Bronze output by reading it back
    print("\nVerifying Bronze datasets...")

    bronze_trips_df = spark.read.parquet(bronze_trips_path)
    bronze_zones_df = spark.read.parquet(bronze_zones_path)

    raw_trips_count = trips_df.count()
    bronze_trips_count = bronze_trips_df.count()

    raw_zones_count = zones_df.count()
    bronze_zones_count = bronze_zones_df.count()

    print("\nBRONZE VALIDATION RESULTS")
    print("-------------------------")
    print("Raw taxi trips:", raw_trips_count)
    print("Bronze taxi trips:", bronze_trips_count)
    print("Raw taxi zones:", raw_zones_count)
    print("Bronze taxi zones:", bronze_zones_count)

    # Confirm that the row counts match
    if (
        raw_trips_count == bronze_trips_count
        and raw_zones_count == bronze_zones_count
    ):
        print("\nBRONZE VALIDATION PASSED!")
    else:
        print("\nBRONZE VALIDATION FAILED!")

finally:
    # Always stop Spark, even if an error occurs
    spark.stop()
    print("\nSpark session stopped.")


spark = (
    SparkSession.builder
    .appName("NYC Taxi Bronze Layer")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)
