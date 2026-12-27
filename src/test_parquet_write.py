
import os
import sys
import tempfile
import shutil

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

test_dir = os.path.abspath("data/bronze/write_test_parquet")
test_uri = "file:///" + test_dir.replace("\\", "/")

spark = (
    SparkSession.builder
    .appName("Test Parquet Write")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config(
        "spark.hadoop.fs.file.impl",
        "org.apache.hadoop.fs.RawLocalFileSystem"
    )
    .getOrCreate()
)

try:
    test_df = spark.createDataFrame(
        [(1, "test"), (2, "success")],
        ["id", "value"]
    )

    test_df.write.mode("overwrite").parquet(test_uri)

    result_df = spark.read.parquet(test_uri)
    result_df.show()

    print("PARQUET WRITE TEST PASSED")

finally:
    spark.stop()
