"""SparkSession factory with environment-aware configuration."""
from __future__ import annotations
import os
from enum import Enum
from typing import Optional
from pyspark.sql import SparkSession


class SparkTarget(str, Enum):
    LOCAL = "local"
    EMR = "emr"
    DATABRICKS = "databricks"


def get_spark_session(
    app_name: str,
    target: Optional[SparkTarget] = None,
    executor_memory: str = "4g",
    num_executors: int = 4,
    extra_configs: Optional[dict[str, str]] = None,
) -> SparkSession:
    """
    Build and return a configured SparkSession.

    Automatically selects LOCAL in dev environments and EMR in production
    based on the PIPELINE_ENV environment variable.
    """
    env = os.getenv("PIPELINE_ENV", "local")
    if target is None:
        target = SparkTarget.LOCAL if env == "local" else SparkTarget.EMR

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )

    if target == SparkTarget.LOCAL:
        builder = builder.master("local[*]").config("spark.driver.memory", executor_memory)

    elif target == SparkTarget.EMR:
        builder = (
            builder
            .config("spark.executor.memory", executor_memory)
            .config("spark.executor.instances", str(num_executors))
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "com.amazonaws.auth.InstanceProfileCredentialsProvider")
        )

    elif target == SparkTarget.DATABRICKS:
        builder = builder.config("spark.databricks.delta.preview.enabled", "true")

    for k, v in (extra_configs or {}).items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
