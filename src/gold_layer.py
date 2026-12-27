
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum as spark_sum,
    avg,
    round as spark_round,
    hour,
    date_format,
    desc
)

# ==================================================
# 1. CREATE SPARK SESSION
# ==================================================

spark = (
    SparkSession.builder
    .appName("NYC Taxi Gold Layer")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

print("Spark started successfully!")

try:
    # ==================================================
    # 2. DEFINE PATHS
    # ==================================================

    silver_trips_path = "data/silver/yellow_trips"
    silver_zones_path = "data/silver/taxi_zones"
    gold_path = "data/gold"

    # ==================================================
    # 3. READ SILVER DATA
    # ==================================================

    print("\nReading Silver taxi trips...")
    trips = spark.read.parquet(silver_trips_path)

    print("Reading Silver taxi zones...")
    zones = spark.read.parquet(silver_zones_path)

    total_trips = trips.count()

    print("Silver trip records:", total_trips)
    print("Silver taxi zones:", zones.count())

    # ==================================================
    # 4. DAILY TRIP SUMMARY
    # ==================================================

    print("\nCreating daily trip summary...")

    daily_summary = (
        trips.groupBy("pickup_date")
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                avg("trip_distance"), 2
            ).alias("avg_trip_distance"),
            spark_round(
                avg("trip_duration_minutes"), 2
            ).alias("avg_trip_duration_minutes"),
            spark_round(
                avg("fare_amount"), 2
            ).alias("avg_fare_amount"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue")
        )
        .orderBy("pickup_date")
    )

    # ==================================================
    # 5. PAYMENT TYPE ANALYSIS
    # ==================================================

    print("Creating payment analysis...")

    payment_analysis = (
        trips.groupBy("payment_type")
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                spark_sum("fare_amount"), 2
            ).alias("total_fare"),
            spark_round(
                spark_sum("tip_amount"), 2
            ).alias("total_tips"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue"),
            spark_round(
                avg("total_amount"), 2
            ).alias("avg_total_amount")
        )
        .orderBy(desc("total_trips"))
    )

    # ==================================================
    # 6. PICKUP ZONE ANALYSIS
    # ==================================================

    print("Creating pickup zone analysis...")

    pickup_zone_analysis = (
        trips.groupBy("PULocationID")
        .agg(
            count("*").alias("pickup_trips"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("pickup_revenue"),
            spark_round(
                avg("trip_distance"), 2
            ).alias("avg_trip_distance")
        )
        .join(
            zones.select(
                col("LocationID").alias("PULocationID"),
                col("Borough").alias("pickup_borough"),
                col("Zone").alias("pickup_zone"),
                col("service_zone").alias("pickup_service_zone")
            ),
            on="PULocationID",
            how="left"
        )
        .orderBy(desc("pickup_trips"))
    )

    # ==================================================
    # 7. DROPOFF ZONE ANALYSIS
    # ==================================================

    print("Creating drop-off zone analysis...")

    dropoff_zone_analysis = (
        trips.groupBy("DOLocationID")
        .agg(
            count("*").alias("dropoff_trips"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("dropoff_revenue")
        )
        .join(
            zones.select(
                col("LocationID").alias("DOLocationID"),
                col("Borough").alias("dropoff_borough"),
                col("Zone").alias("dropoff_zone"),
                col("service_zone").alias("dropoff_service_zone")
            ),
            on="DOLocationID",
            how="left"
        )
        .orderBy(desc("dropoff_trips"))
    )

    # ==================================================
    # 8. HOURLY TRIP ANALYSIS
    # ==================================================

    print("Creating hourly trip analysis...")

    hourly_analysis = (
        trips.withColumn(
            "pickup_hour",
            hour("tpep_pickup_datetime")
        )
        .groupBy("pickup_hour")
        .agg(
            count("*").alias("total_trips"),
            spark_round(
                avg("trip_duration_minutes"), 2
            ).alias("avg_trip_duration_minutes"),
            spark_round(
                avg("total_amount"), 2
            ).alias("avg_total_amount"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue")
        )
        .orderBy("pickup_hour")
    )

    # ==================================================
    # 9. REVENUE ANALYSIS BY DATE
    # ==================================================

    print("Creating revenue analysis...")

    revenue_analysis = (
        trips.groupBy("pickup_date")
        .agg(
            spark_round(
                spark_sum("fare_amount"), 2
            ).alias("fare_revenue"),
            spark_round(
                spark_sum("tip_amount"), 2
            ).alias("tip_revenue"),
            spark_round(
                spark_sum("tolls_amount"), 2
            ).alias("toll_revenue"),
            spark_round(
                spark_sum("total_amount"), 2
            ).alias("total_revenue"),
            count("*").alias("total_trips")
        )
        .orderBy("pickup_date")
    )

    # ==================================================
    # 10. WRITE GOLD DATASETS
    # ==================================================

    print("\nWriting Gold datasets...")

    outputs = {
        "daily_trip_summary": daily_summary,
        "payment_analysis": payment_analysis,
        "pickup_zone_analysis": pickup_zone_analysis,
        "dropoff_zone_analysis": dropoff_zone_analysis,
        "hourly_trip_analysis": hourly_analysis,
        "revenue_analysis": revenue_analysis
    }

    for name, dataframe in outputs.items():
        output_path = f"{gold_path}/{name}"

        (
            dataframe.write
            .mode("overwrite")
            .parquet(output_path)
        )

        print(f"{name} written successfully: {output_path}")

    # ==================================================
    # 11. VALIDATE GOLD DATASETS
    # ==================================================

    print("\nGOLD LAYER VALIDATION")
    print("---------------------")

    validation_passed = True

    for name, dataframe in outputs.items():
        saved_df = spark.read.parquet(
            f"{gold_path}/{name}"
        )

        output_count = saved_df.count()

        print(f"{name}: {output_count} rows")

        if output_count == 0:
            validation_passed = False
            print(f"WARNING: {name} is empty!")

    # Check that daily and hourly summaries preserve
    # the total number of Silver trip records.
    daily_trip_count = (
        spark.read.parquet(
            f"{gold_path}/daily_trip_summary"
        )
        .agg(spark_sum("total_trips"))
        .first()[0]
    )

    hourly_trip_count = (
        spark.read.parquet(
            f"{gold_path}/hourly_trip_analysis"
        )
        .agg(spark_sum("total_trips"))
        .first()[0]
    )

    print("\nTrip count reconciliation:")
    print("Silver trips:", total_trips)
    print("Daily summary trips:", daily_trip_count)
    print("Hourly summary trips:", hourly_trip_count)

    if (
        daily_trip_count == total_trips
        and hourly_trip_count == total_trips
    ):
        print("\nTrip count reconciliation PASSED!")
    else:
        validation_passed = False
        print("\nTrip count reconciliation FAILED!")

    if validation_passed:
        print("\nGOLD LAYER VALIDATION PASSED!")
    else:
        print("\nGOLD LAYER VALIDATION FAILED!")

    # ==================================================
    # 12. DISPLAY SAMPLE OUTPUTS
    # ==================================================

    print("\nDAILY TRIP SUMMARY")
    daily_summary.show(10, truncate=False)

    print("\nPAYMENT ANALYSIS")
    payment_analysis.show(truncate=False)

    print("\nTOP 10 PICKUP ZONES")
    pickup_zone_analysis.show(10, truncate=False)

    print("\nHOURLY TRIP ANALYSIS")
    hourly_analysis.show(24, truncate=False)

    print("\nREVENUE ANALYSIS")
    revenue_analysis.show(10, truncate=False)

finally:
    spark.stop()
    print("\nSpark session stopped.")
