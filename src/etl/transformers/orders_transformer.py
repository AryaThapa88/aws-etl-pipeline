"""
Orders Transformer — Raw → Processed zone.

Reads raw orders (Parquet) from S3 raw zone, applies:
  - Schema enforcement & type casting
  - Deduplication on (order_id, updated_at) with latest-wins logic
  - Enrichment: status normalization, derived amount columns
  - Partitioned Parquet write to processed zone

Idempotent: rewrites the target date partition on each run.
"""
from __future__ import annotations

import argparse
import sys
from datetime import date
from typing import Optional

import yaml
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType,
    StructField, StructType, TimestampType,
)

from src.quality.validator import run_quality_gate
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark_session

log = get_logger(__name__)

RAW_SCHEMA = StructType([
    StructField("order_id",        StringType(),        False),
    StructField("customer_id",     StringType(),        False),
    StructField("product_id",      StringType(),        False),
    StructField("quantity",        IntegerType(),       True),
    StructField("unit_price",      DecimalType(12, 4),  True),
    StructField("currency",        StringType(),        True),
    StructField("status",          StringType(),        True),
    StructField("created_at",      TimestampType(),     True),
    StructField("updated_at",      TimestampType(),     True),
    StructField("shipping_country",StringType(),        True),
])

STATUS_MAP = {
    "placed": "PLACED", "confirmed": "CONFIRMED", "shipped": "SHIPPED",
    "delivered": "DELIVERED", "cancelled": "CANCELLED", "refunded": "REFUNDED",
}


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    log.info("Reading raw orders", extra={"path": path})
    return (
        spark.read.schema(RAW_SCHEMA)
        .option("mode", "PERMISSIVE")
        .parquet(path)
    )


def deduplicate(df: DataFrame) -> DataFrame:
    """Latest-wins dedup per order_id using window ranking."""
    w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
    return (
        df.withColumn("_rank", F.row_number().over(w))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def normalize_status(df: DataFrame) -> DataFrame:
    mapping = F.create_map(*[x for k, v in STATUS_MAP.items() for x in (F.lit(k), F.lit(v))])
    return df.withColumn(
        "status",
        F.coalesce(mapping[F.lower(F.col("status"))], F.upper(F.col("status"))),
    )


def enrich(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("gross_amount", F.col("quantity").cast(DecimalType(12, 4)) * F.col("unit_price"))
        .withColumn("is_international", F.when(F.col("shipping_country") != "US", True).otherwise(False))
        .withColumn("order_date", F.to_date(F.col("created_at")))
        .withColumn("processing_timestamp", F.current_timestamp())
        .withColumn("year",  F.year("order_date"))
        .withColumn("month", F.month("order_date"))
        .withColumn("day",   F.dayofmonth("order_date"))
    )


def write_processed(df: DataFrame, base_path: str, partition_date: date) -> None:
    path = f"{base_path}/year={partition_date.year}/month={partition_date.month:02d}/day={partition_date.day:02d}"
    log.info("Writing processed orders", extra={"path": path})
    (
        df.drop("year", "month", "day")
        .coalesce(8)
        .write.mode("overwrite")
        .parquet(path)
    )
    log.info("Write complete", extra={"path": path})


def transform(
    spark: SparkSession,
    raw_path: str,
    processed_path: str,
    partition_date: date,
    quality_suite: Optional[str] = None,
) -> None:
    df = read_raw(spark, raw_path)
    df = deduplicate(df)
    df = normalize_status(df)
    df = enrich(df)
    if quality_suite:
        run_quality_gate(df, suite_name=quality_suite, spark=spark)
    write_processed(df, processed_path, partition_date)


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env",  required=True, choices=["local", "dev", "prod"])
    parser.add_argument("--date", required=True, help="YYYY-MM-DD")
    parser.add_argument("--skip-quality", action="store_true")
    args = parser.parse_args(argv or sys.argv[1:])

    with open("config/pipeline_config.yaml") as f:
        cfg = yaml.safe_load(f)["environments"][args.env]

    dt = date.fromisoformat(args.date)
    raw_path = f"s3a://{cfg['s3']['raw_bucket']}/orders/year={dt.year}/month={dt.month:02d}/day={dt.day:02d}"
    processed_path = f"s3a://{cfg['s3']['processed_bucket']}/orders"

    spark = get_spark_session(app_name=f"orders-transformer-{args.date}", executor_memory=cfg["spark"].get("executor_memory","4g"))
    transform(spark, raw_path, processed_path, dt, quality_suite=None if args.skip_quality else "orders_processed_suite")
    spark.stop()


if __name__ == "__main__":
    main()
