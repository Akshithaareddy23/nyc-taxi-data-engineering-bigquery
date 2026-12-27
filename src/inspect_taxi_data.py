
import os
import sys
from pyspark.sql.functions import col, sum, when

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

# Create Spark session
spark = (
    SparkSession.builder
    .appName("NYC Taxi Data Inspection")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)

print("Spark started successfully!")

# Read the Parquet dataset
file_path = "data/raw/yellow_tripdata_2025-01.parquet"

df = spark.read.parquet(file_path)

# Display column names
print("\nCOLUMN NAMES:")
print(df.columns)

# Display schema
print("\nDATA SCHEMA:")
df.printSchema()
print("\nDATA TYPES OF ALL COLUMNS:")

for column_name, data_type in df.dtypes:
    print(column_name, ":", data_type)

# Display first 10 records
print("\nFIRST 10 RECORDS:")
df.show(10, truncate=False)
# Total number of records
print("Total Rows:", df.count())

# Total number of columns
print("Total Columns:", len(df.columns))

# Display all column names
print("Column Names:", df.columns)



# NULL value analysis

print("\nNULL VALUE ANALYSIS")

# Step 1: Calculate NULL count for every column
null_counts = df.select([
    sum(
        when(col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in df.columns
])

# Step 2: Convert the single result row into a Python dictionary
null_dict = null_counts.first().asDict()

# Step 3: Get the total number of records
total_rows = df.count()

# Step 4: Display NULL counts and missing percentages
print("\nCOLUMN NAME | NULL COUNT | MISSING PERCENTAGE")
print("-" * 55)

for column_name, null_count in null_dict.items():
    missing_percentage = (null_count / total_rows) * 100

    print(
        f"{column_name:30} | "
        f"{null_count:10} | "
        f"{missing_percentage:.2f}%"
    )

# Step 5: Display only columns containing NULL values
print("\nCOLUMNS CONTAINING NULL VALUES:")

for column_name, null_count in null_dict.items():
    if null_count > 0:
        percentage = (null_count / total_rows) * 100

        print(
            f"{column_name}: "
            f"{null_count} NULL values "
            f"({percentage:.2f}%)"
        )

# Investigate whether NULL values occur in the same records


# NULL PATTERN ANALYSIS

print("\nNULL PATTERN ANALYSIS")

affected_columns = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee"
]

# Count records where all five columns are NULL
all_five_condition = None

for c in affected_columns:
    condition = col(c).isNull()

    if all_five_condition is None:
        all_five_condition = condition
    else:
        all_five_condition = all_five_condition & condition

all_five_null = df.filter(all_five_condition).count()

print("Records where all five columns are NULL:", all_five_null)

# Count records where at least one of the five columns is NULL
any_null_condition = None

for c in affected_columns:
    condition = col(c).isNull()

    if any_null_condition is None:
        any_null_condition = condition
    else:
        any_null_condition = any_null_condition | condition

any_null = df.filter(any_null_condition).count()

print("Records where at least one of the five columns is NULL:", any_null)


# DUPLICATE RECORD ANALYSIS

print("\nDUPLICATE RECORD ANALYSIS")

# Count distinct rows across all columns
distinct_rows = df.distinct().count()

# Calculate exact duplicate rows beyond the first occurrence
duplicate_rows = df.count() - distinct_rows

print("Total records:", df.count())
print("Distinct records:", distinct_rows)
print("Duplicate rows beyond first occurrence:", duplicate_rows)


# INVALID RECORD ANALYSIS

print("\nINVALID RECORD ANALYSIS")

# 1. Trips with negative distance
negative_distance = df.filter(
    col("trip_distance") < 0
).count()

# 2. Trips with negative fare
negative_fare = df.filter(
    col("fare_amount") < 0
).count()

# 3. Trips where drop-off occurs before pickup
invalid_timestamps = df.filter(
    col("tpep_dropoff_datetime") <
    col("tpep_pickup_datetime")
).count()

# 4. Trips with zero duration
zero_duration = df.filter(
    col("tpep_dropoff_datetime") ==
    col("tpep_pickup_datetime")
).count()

print("Records with negative trip distance:", negative_distance)
print("Records with negative fare amount:", negative_fare)
print("Records with drop-off before pickup:", invalid_timestamps)
print("Records with zero trip duration:", zero_duration)


# INVESTIGATE NEGATIVE FARES

print("\nNEGATIVE FARE INVESTIGATION")

negative_fare_df = df.filter(
    col("fare_amount") < 0
)

print("Sample negative fare records:")

negative_fare_df.select(
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount"
).show(10, truncate=False)

print("Negative fare amount distribution:")

negative_fare_df.select(
    "fare_amount"
).summary(
    "count", "min", "25%", "50%", "75%", "max"
).show()


# PAYMENT TYPE ANALYSIS

print("\nPAYMENT TYPE ANALYSIS")

df.groupBy("payment_type") \
    .count() \
    .orderBy("payment_type") \
    .show(truncate=False)

print("\nPAYMENT TYPE DISTRIBUTION FOR NEGATIVE FARES")

negative_fare_df.groupBy("payment_type") \
    .count() \
    .orderBy("payment_type") \
    .show(truncate=False)


# VERIFY PAYMENT TYPE 0 AND NULL VALUE RELATIONSHIP

print("\nPAYMENT TYPE 0 AND NULL RELATIONSHIP")

affected_columns = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee"
]

# Records where payment_type is 0
payment_zero_count = df.filter(
    col("payment_type") == 0
).count()

# Records where all five columns are NULL
all_five_null_count = df.filter(
    col("passenger_count").isNull() &
    col("RatecodeID").isNull() &
    col("store_and_fwd_flag").isNull() &
    col("congestion_surcharge").isNull() &
    col("Airport_fee").isNull()
).count()

# Records satisfying both conditions
both_conditions_count = df.filter(
    (col("payment_type") == 0) &
    col("passenger_count").isNull() &
    col("RatecodeID").isNull() &
    col("store_and_fwd_flag").isNull() &
    col("congestion_surcharge").isNull() &
    col("Airport_fee").isNull()
).count()

print("Records with payment_type = 0:", payment_zero_count)
print("Records where all five columns are NULL:", all_five_null_count)
print("Records satisfying both conditions:", both_conditions_count)


# RATE CODE ANALYSIS

print("\nRATE CODE ANALYSIS")

# Count records for each rate code, including NULL values
df.groupBy("RatecodeID") \
    .count() \
    .orderBy("RatecodeID") \
    .show(truncate=False)

# Display the distribution of non-NULL rate codes
print("\nNON-NULL RATE CODE DISTRIBUTION")

df.filter(
    col("RatecodeID").isNotNull()
).groupBy("RatecodeID") \
    .count() \
    .orderBy("RatecodeID") \
    .show(truncate=False)


# TAXI ZONE LOOKUP ANALYSIS

print("\nTAXI ZONE LOOKUP ANALYSIS")

zone_file_path = "data/raw/taxi_zone_lookup.csv"

# Read the taxi zone lookup CSV
zones_df = spark.read.option(
    "header", True
).option(
    "inferSchema", True
).csv(zone_file_path)

# Display the schema
print("\nZONE LOOKUP SCHEMA:")
zones_df.printSchema()

# Display the first 10 records
print("\nFIRST 10 TAXI ZONES:")
zones_df.show(10, truncate=False)

# Display row and column counts
print("Total zone lookup rows:", zones_df.count())
print("Total zone lookup columns:", len(zones_df.columns))

# Display column names
print("Zone lookup column names:", zones_df.columns)

# Check exact duplicate rows
zone_distinct_count = zones_df.distinct().count()

print("Distinct zone lookup rows:", zone_distinct_count)
print(
    "Exact duplicate zone rows:",
    zones_df.count() - zone_distinct_count
)

# Check NULL values in every lookup column
print("\nZONE LOOKUP NULL ANALYSIS")

zone_null_counts = zones_df.select([
    sum(
        when(col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in zones_df.columns
])

zone_null_counts.show(truncate=False)


# TAXI ZONE ID VALIDATION

print("\nTAXI ZONE ID VALIDATION")

# Get all valid zone IDs from the lookup dataset
valid_zone_ids = zones_df.select(
    col("LocationID")
).distinct()

# Find pickup IDs missing from the lookup
missing_pickup_ids = df.select(
    col("PULocationID").alias("LocationID")
).distinct().join(
    valid_zone_ids,
    on="LocationID",
    how="left_anti"
)

# Find drop-off IDs missing from the lookup
missing_dropoff_ids = df.select(
    col("DOLocationID").alias("LocationID")
).distinct().join(
    valid_zone_ids,
    on="LocationID",
    how="left_anti"
)

print(
    "Distinct pickup IDs missing from lookup:",
    missing_pickup_ids.count()
)

missing_pickup_ids.orderBy("LocationID").show(
    truncate=False
)

print(
    "Distinct drop-off IDs missing from lookup:",
    missing_dropoff_ids.count()
)

missing_dropoff_ids.orderBy("LocationID").show(
    truncate=False
)

spark.stop()


