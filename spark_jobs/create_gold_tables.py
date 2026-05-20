"""
create_gold_tables.py
---------------------
Silver -> Gold layer.

Reads the cleaned silver dataset and produces four business-ready
aggregate tables, each written as parquet under /data/gold/<table_name>/.

Tables:
  - daily_revenue       (one row per pickup_date)
  - peak_hours          (one row per hour-of-day)
  - vendor_performance  (one row per vendor_id)
  - payment_analysis    (one row per payment_type)

Usage:
    spark-submit spark_jobs/create_gold_tables.py \\
        --input  data/silver \\
        --output data/gold
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
log = logging.getLogger("create_gold_tables")


PAYMENT_TYPE_NAMES = {
    1: "credit_card",
    2: "cash",
    3: "no_charge",
    4: "dispute",
    5: "unknown",
    6: "voided_trip",
}


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("create_gold_tables")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .getOrCreate()
    )


# ---------------------------------------------------------------------------
# Gold builders
# ---------------------------------------------------------------------------
def build_daily_revenue(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("pickup_date")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("trip_distance"), 3).alias("avg_trip_distance"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
        )
        .withColumnRenamed("pickup_date", "date")
        .orderBy("date")
    )


def build_peak_hours(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("pickup_hour")
        .agg(
            F.count("*").alias("num_trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("passenger_count"), 2).alias("avg_passengers"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        )
        .withColumnRenamed("pickup_hour", "hour")
        .orderBy("hour")
    )


def build_vendor_performance(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("vendor_id")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("trip_distance"), 3).alias("avg_distance"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        )
        .orderBy(F.desc("total_revenue"))
    )


def build_payment_analysis(silver: DataFrame, spark: SparkSession) -> DataFrame:
    mapping_rows = [(k, v) for k, v in PAYMENT_TYPE_NAMES.items()]
    mapping_df = spark.createDataFrame(mapping_rows, ["payment_type", "payment_type_name"])

    agg = silver.groupBy("payment_type").agg(
        F.count("*").alias("total_trips"),
        F.round(F.sum("total_amount"), 2).alias("total_amount"),
    )

    total_trips = agg.agg(F.sum("total_trips")).collect()[0][0] or 1

    return (
        agg.join(mapping_df, on="payment_type", how="left")
        .withColumn(
            "share_of_trips_pct",
            F.round(F.col("total_trips") * 100.0 / F.lit(total_trips), 2),
        )
        .select(
            "payment_type",
            "payment_type_name",
            "total_trips",
            "total_amount",
            "share_of_trips_pct",
        )
        .orderBy(F.desc("total_trips"))
    )


# ---------------------------------------------------------------------------
# IO helpers
# ---------------------------------------------------------------------------
def write_gold(df: DataFrame, out_dir: Path, name: str) -> None:
    path = out_dir / name
    log.info("writing %s -> %s", name, path)
    (df.coalesce(1).write.mode("overwrite").parquet(str(path)))
    log.info("rows written: %s", f"{df.count():,}")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------
def main() -> int:
    parser = argparse.ArgumentParser(description="Build gold tables from silver layer")
    parser.add_argument("--input", default="data/silver")
    parser.add_argument("--output", default="data/gold")
    args = parser.parse_args()

    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)

    spark = build_spark()
    try:
        silver = spark.read.parquet(args.input)
        log.info("silver row count: %s", f"{silver.count():,}")

        write_gold(build_daily_revenue(silver), out_dir, "daily_revenue")
        write_gold(build_peak_hours(silver), out_dir, "peak_hours")
        write_gold(build_vendor_performance(silver), out_dir, "vendor_performance")
        write_gold(build_payment_analysis(silver, spark), out_dir, "payment_analysis")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
