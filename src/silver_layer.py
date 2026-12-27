
import os
import sys

# Use the current Python interpreter for Spark
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    lit,
    concat_ws,
    to_date,
    round as spark_round,
    unix_timestamp
)

# ==================================================
# 1. CREATE SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("NYC Taxi Silver Layer")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

print("Spark started successfully!")

try:
    # ==================================================
    # 2. DEFINE INPUT AND OUTPUT PATHS
    # ==================================================

    bronze_trips_path = "data/bronze/yellow_trips"
    bronze_zones_path = "data/bronze/taxi_zones"

    silver_trips_path = "data/silver/yellow_trips"
    silver_zones_path = "data/silver/taxi_zones"
    quarantine_path = "data/quarantine/yellow_trips"

    # ==================================================
    # 3. READ BRONZE DATASETS
    # ==================================================

    print("\nReading Bronze taxi trips...")
    trips = spark.read.parquet(bronze_trips_path)

    print("Reading Bronze taxi zones...")
    zones = spark.read.parquet(bronze_zones_path)

    initial_count = trips.count()
    print("Initial Bronze trip records:", initial_count)

    # ==================================================
    # 4. IDENTIFY DATA QUALITY ISSUES
    # ==================================================

    print("\nIdentifying invalid records...")

    missing_timestamp = (
        col("tpep_pickup_datetime").isNull()
        | col("tpep_dropoff_datetime").isNull()
    )

    dropoff_before_pickup = (
        col("tpep_dropoff_datetime")
        < col("tpep_pickup_datetime")
    )

    zero_duration = (
        col("tpep_dropoff_datetime")
        == col("tpep_pickup_datetime")
    )

    negative_fare = col("fare_amount") < 0

    negative_distance = col("trip_distance") < 0

    # Store all applicable issue labels in one column.
    flagged = trips.withColumn(
        "quality_issue",
        concat_ws(
            ", ",
            when(missing_timestamp, lit("MISSING_TIMESTAMP")),
            when(
                dropoff_before_pickup,
                lit("DROPOFF_BEFORE_PICKUP")
            ),
            when(zero_duration, lit("ZERO_DURATION")),
            when(negative_fare, lit("NEGATIVE_FARE")),
            when(negative_distance, lit("NEGATIVE_DISTANCE"))
        )
    )

    # ==================================================
    # 5. SEPARATE CLEAN AND QUARANTINED RECORDS
    # ==================================================

    print("\nSeparating clean and invalid records...")

    invalid_condition = (
        missing_timestamp
        | dropoff_before_pickup
        | zero_duration
        | negative_fare
        | negative_distance
    )

    quarantine_df = flagged.filter(invalid_condition)

    clean_df = flagged.filter(~invalid_condition)

    # ==================================================
    # 6. TRANSFORM CLEAN RECORDS
    # ==================================================

    print("\nApplying Silver transformations...")

    # TIMESTAMP_NTZ cannot be cast directly to BIGINT
    # in this Spark configuration. Convert timestamps
    # to Unix seconds before calculating duration.
    clean_df = (
        clean_df
        .withColumn(
            "trip_duration_minutes",
            spark_round(
                (
                    unix_timestamp(
                        col("tpep_dropoff_datetime")
                    )
                    - unix_timestamp(
                        col("tpep_pickup_datetime")
                    )
                ) / 60.0,
                2
            )
        )
        .withColumn(
            "pickup_date",
            to_date(col("tpep_pickup_datetime"))
        )
        .drop("quality_issue")
    )

    # Preserve the zone lookup data without unnecessary
    # modifications or row removal.
    silver_zones = zones

    # ==================================================
    # 7. WRITE SILVER AND QUARANTINE DATASETS
    # ==================================================

    print("\nWriting clean taxi trips to Silver...")
    clean_df.write.mode("overwrite").parquet(
        silver_trips_path
    )
    print("Clean taxi trips written successfully!")

    print("\nWriting taxi zones to Silver...")
    silver_zones.write.mode("overwrite").parquet(
        silver_zones_path
    )
    print("Taxi zones written successfully!")

    print("\nWriting invalid records to quarantine...")
    quarantine_df.write.mode("overwrite").parquet(
        quarantine_path
    )
    print("Quarantined records written successfully!")

    # ==================================================
    # 8. VALIDATE SAVED OUTPUTS
    # ==================================================

    print("\nValidating Silver datasets...")

    silver_trips = spark.read.parquet(silver_trips_path)
    verified_zones = spark.read.parquet(silver_zones_path)
    quarantined_trips = spark.read.parquet(quarantine_path)

    silver_count = silver_trips.count()
    quarantine_count = quarantined_trips.count()
    zones_count = verified_zones.count()

    print("\nSILVER LAYER RESULTS")
    print("--------------------")
    print("Initial Bronze trips:", initial_count)
    print("Clean Silver trips:", silver_count)
    print("Quarantined trips:", quarantine_count)
    print("Silver taxi zones:", zones_count)

    print("\nDATA QUALITY COUNTS")
    print("-------------------")

    print(
        "Negative fare records:",
        trips.filter(col("fare_amount") < 0).count()
    )

    print(
        "Negative distance records:",
        trips.filter(col("trip_distance") < 0).count()
    )

    print(
        "Drop-off before pickup:",
        trips.filter(dropoff_before_pickup).count()
    )

    print(
        "Zero-duration trips:",
        trips.filter(zero_duration).count()
    )

    print(
        "Payment type 0 in Bronze:",
        trips.filter(col("payment_type") == 0).count()
    )

    print(
        "Payment type 0 in Silver:",
        silver_trips.filter(col("payment_type") == 0).count()
    )

    # Verify that every input row is either clean or
    # quarantined, and that the zone lookup is preserved.
    if (
        silver_count + quarantine_count == initial_count
        and zones_count == 265
    ):
        print("\nSILVER VALIDATION PASSED!")
    else:
        print("\nSILVER VALIDATION FAILED!")

    # ==================================================
    # 9. QUARANTINE REASON SUMMARY
    # ==================================================

    print("\nQUARANTINE REASON SUMMARY")
    print("-------------------------")

    quarantine_df.groupBy("quality_issue").count().orderBy(
        col("count").desc()
    ).show(30, truncate=False)

    # ==================================================
    # 10. DISPLAY SILVER SCHEMA AND SAMPLE RECORDS
    # ==================================================

    print("\nSILVER DATA SCHEMA")
    silver_trips.printSchema()

    print("\nFIRST 10 SILVER RECORDS")
    silver_trips.show(10, truncate=False)

finally:
    spark.stop()
    print("\nSpark session stopped.")
