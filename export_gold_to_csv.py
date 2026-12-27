
import os
from pathlib import Path

from pyspark.sql import SparkSession

# Project directory
PROJECT_DIR = Path(__file__).resolve().parent
GOLD_DIR = PROJECT_DIR / "data" / "gold"
EXPORT_DIR = PROJECT_DIR / "data" / "bigquery_export"

# Output folders created by gold_layer.py
TABLES = [
    "daily_trip_summary",
    "dropoff_zone_analysis",
    "hourly_trip_analysis",
    "payment_analysis",
    "pickup_zone_analysis",
    "revenue_analysis",
]


spark = (
    SparkSession.builder
    .appName("GoldToCSVExport")
    .config("spark.hadoop.fs.file.impl",
            "org.apache.hadoop.fs.RawLocalFileSystem")
    .config("spark.hadoop.io.native.lib.available", "false")
    .getOrCreate()
)

try:
    for table_name in TABLES:
        source = GOLD_DIR / table_name
        destination = EXPORT_DIR / table_name

        if not source.exists():
            print(f"SKIPPING: {source} does not exist.")
            continue

        parquet_files = list(source.glob("*.parquet"))

        if not parquet_files:
            print(f"SKIPPING: No Parquet files in {source}")
            continue

        print(f"\nExporting: {table_name}")

        df = spark.read.parquet(str(source))
        df.printSchema()
        print("Row count:", df.count())

        # One CSV file per analytics output
        (
            df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", "true")
            .option("encoding", "UTF-8")
            .csv(str(destination))
        )

        print(f"Export completed: {destination}")

    print("\nAll available Gold outputs have been processed.")

finally:
    spark.stop()
