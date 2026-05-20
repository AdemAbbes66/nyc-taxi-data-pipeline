"""
clean_trips.py
--------------
Bronze -> Silver layer.

Reads all raw monthly Parquet files from /data/raw, applies cleaning rules,
casts types, drops duplicates, and writes a single partitioned silver
dataset to /data/silver.

Cleaning rules:
  - fare_amount    > 0
  - trip_distance  > 0
  - passenger_count between 1 and 8
  - tpep_pickup_datetime  <= tpep_dropoff_datetime
  - drop rows with null pickup or dropoff datetime
  - drop exact duplicates on (vendor_id, pickup, dropoff, fare_amount)

Usage:
    spark-submit spark_jobs/clean_trips.py \\
        --input  data/raw \\
        --output data/silver
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
log = logging.getLogger("clean_trips")


# ---------------------------------------------------------------------------
# Spark session
# ---------------------------------------------------------------------------
def build_spark(app_name: str = "clean_trips") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Transformations
# ---------------------------------------------------------------------------
def read_raw(spark: SparkSession, input_path: str) -> DataFrame:
    log.info("reading raw parquet from %s", input_path)
    df = spark.read.parquet(input_path)
    log.info("raw row count: %s", f"{df.count():,}")
    return df


def standardize_schema(df: DataFrame) -> DataFrame:
    """Normalize column names. TLC has used both VendorID and vendor_id."""
    rename_map = {
        "VendorID": "vendor_id",
        "tpep_pickup_datetime": "pickup_datetime",
        "tpep_dropoff_datetime": "dropoff_datetime",
        "RatecodeID": "rate_code_id",
        "PULocationID": "pu_location_id",
        "DOLocationID": "do_location_id",
        "passenger_count": "passenger_count",
        "trip_distance": "trip_distance",
        "fare_amount": "fare_amount",
        "tip_amount": "tip_amount",
        "tolls_amount": "tolls_amount",
        "total_amount": "total_amount",
        "payment_type": "payment_type",
        "store_and_fwd_flag": "store_and_fwd_flag",
    }
    for old, new in rename_map.items():
        if old in df.columns and old != new:
            df = df.withColumnRenamed(old, new)
    return df


def apply_cleaning_rules(df: DataFrame) -> DataFrame:
    """Drop bad rows + cast types."""

    before = df.count()

    df = (
        df.filter(F.col("pickup_datetime").isNotNull())
          .filter(F.col("dropoff_datetime").isNotNull())
          .filter(F.col("pickup_datetime") <= F.col("dropoff_datetime"))
          .filter(F.col("fare_amount") > 0)
          .filter(F.col("trip_distance") > 0)
          .filter(F.col("passenger_count").between(1, 8))
    )

    # Cast a few columns to stable types
    df = (
        df.withColumn("vendor_id", F.col("vendor_id").cast(IntegerType()))
          .withColumn("passenger_count", F.col("passenger_count").cast(IntegerType()))
          .withColumn("payment_type", F.col("payment_type").cast(IntegerType()))
    )

    # Derived columns useful downstream
    df = (
        df.withColumn("pickup_date", F.to_date("pickup_datetime"))
          .withColumn("pickup_hour", F.hour("pickup_datetime"))
          .withColumn("pickup_dow", F.dayofweek("pickup_datetime"))
          .withColumn(
              "trip_duration_min",
              (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60.0,
          )
    )

    # Drop unrealistic trip durations (>= 6 hours or <= 0 min)
    df = df.filter((F.col("trip_duration_min") > 0) & (F.col("trip_duration_min") < 360))

    df = df.dropDuplicates(
        ["vendor_id", "pickup_datetime", "dropoff_datetime", "fare_amount"]
    )

    after = df.count()
    log.info(
        "cleaning kept %s rows out of %s (%.2f%% dropped)",
        f"{after:,}",
        f"{before:,}",
        100 * (before - after) / max(before, 1),
    )
    return df


def write_silver(df: DataFrame, output_path: str) -> None:
    log.info("writing silver parquet to %s, partitioned by pickup_date", output_path)
    (
        df.write.mode("overwrite")
        .partitionBy("pickup_date")
        .parquet(output_path)
    )
    log.info("silver write complete")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main() -> int:
    parser = argparse.ArgumentParser(description="Clean NYC TLC raw parquet -> silver")
    parser.add_argument("--input", default="data/raw")
    parser.add_argument("--output", default="data/silver")
    args = parser.parse_args()

    spark = build_spark()
    try:
        raw = read_raw(spark, args.input)
        std = standardize_schema(raw)
        clean = apply_cleaning_rules(std)
        write_silver(clean, args.output)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
