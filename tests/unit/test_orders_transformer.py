"""Unit tests for orders_transformer using a local SparkSession."""
from __future__ import annotations
import pytest
from datetime import date, datetime
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType,
    StructField, StructType, TimestampType,
)
from src.etl.transformers.orders_transformer import deduplicate, normalize_status, enrich, RAW_SCHEMA


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[2]").appName("test").getOrCreate()


def make_df(spark, rows):
    return spark.createDataFrame(rows, schema=RAW_SCHEMA)


def test_deduplicate_keeps_latest(spark):
    rows = [
        ("ord-1", "cust-1", "prod-1", 2, None, "USD", "placed",
         datetime(2024,1,1,10,0), datetime(2024,1,1,10,0), "US"),
        ("ord-1", "cust-1", "prod-1", 2, None, "USD", "shipped",
         datetime(2024,1,1,10,0), datetime(2024,1,1,12,0), "US"),
    ]
    df = make_df(spark, rows)
    result = deduplicate(df).collect()
    assert len(result) == 1
    assert result[0]["status"] == "shipped"


def test_normalize_status_uppercases(spark):
    rows = [
        ("ord-2", "cust-2", "prod-2", 1, None, "USD", "placed",
         datetime(2024,1,2), datetime(2024,1,2), "US"),
    ]
    df = make_df(spark, rows)
    result = normalize_status(df).collect()
    assert result[0]["status"] == "PLACED"


def test_enrich_adds_gross_amount(spark):
    from decimal import Decimal
    rows = [
        ("ord-3", "cust-3", "prod-3", 3, Decimal("19.99"), "USD", "SHIPPED",
         datetime(2024,1,3), datetime(2024,1,3), "US"),
    ]
    df = make_df(spark, rows)
    result = enrich(df).collect()
    assert float(result[0]["gross_amount"]) == pytest.approx(59.97, rel=1e-3)
    assert result[0]["is_international"] is False
    assert result[0]["order_date"] == date(2024, 1, 3)
