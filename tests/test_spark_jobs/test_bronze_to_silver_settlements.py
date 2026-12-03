from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from spark_jobs.bronze_to_silver_settlements import cast_and_clean_settlements


def _make_raw_settlement_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "settlement_id": "set_120312",
        "transaction_id": "trx_001",
        "transaction_date": "2026-12-01",
        "settlement_date": "2026-12-05",
        "gross_amount": Decimal(250000),
        "fee_amount": Decimal(10000),
        "net_settled_amount": Decimal(240000),
        "settlement_currency": "IDR",
        "applied_fx_rate": Decimal("3.12"),
        "bank_name": "BCA",
    }

    row.update(overrides)
    return row


def _build_raw_settlement_df(
    spark_session: SparkSession,
    row: list[dict[str, Any]],
    include_corrupt_record: bool = False,
) -> DataFrame:
    schema = [
        StructField("settlement_id", StringType(), True),
        StructField("transaction_id", StringType(), True),
        StructField("transaction_date", StringType(), True),
        StructField("settlement_date", StringType(), True),
        StructField("gross_amount", StringType(), True),
        StructField("fee_amount", StringType(), True),
        StructField("net_settled_amount", StringType(), True),
        StructField("settlement_currency", StringType(), True),
        StructField("applied_fx_rate", StringType(), True),
        StructField("bank_name", StringType(), True),
    ]

    if include_corrupt_record:
        schema.append(StructField("_corrupt_record", StringType(), True))

    return spark_session.createDataFrame(row, StructType(schema))


def test_cast_and_clean_settlements_happy_path(spark_session: SparkSession):
    row = [_make_raw_settlement_row(settlement_currency="idr ", bank_name=" bca")]
    df = _build_raw_settlement_df(spark_session, row)

    clean_df = cast_and_clean_settlements(df)
    row_df = clean_df.collect()[0]

    assert len(clean_df.columns) == 10
    assert row_df["settlement_currency"] == "IDR"
    assert row_df["bank_name"] == "BCA"
    assert isinstance(row_df["transaction_date"], date)
    assert isinstance(row_df["settlement_date"], date)
    assert isinstance(row_df["gross_amount"], Decimal)
    assert isinstance(row_df["fee_amount"], Decimal)
    assert isinstance(row_df["applied_fx_rate"], Decimal)
    assert isinstance(row_df["net_settled_amount"], Decimal)
