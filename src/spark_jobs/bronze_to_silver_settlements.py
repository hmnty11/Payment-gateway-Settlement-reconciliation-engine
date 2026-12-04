from __future__ import annotations

import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
)

SUPPORTED_CURRENCIES: tuple[str, ...] = ("IDR", "USD", "SGD", "EUR")

BRONZE_SETTLEMENT_SCHEMA = StructType(
    [
        StructField("_corrupt_record", StringType(), True),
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
)


def cast_and_clean_settlements(df: DataFrame) -> DataFrame:
    selected_column = [
        F.trim(F.col("settlement_id")).cast(StringType()).alias("settlement_id"),
        F.trim(F.col("transaction_id")).cast(StringType()).alias("transaction_id"),
        F.trim(F.col("transaction_date"))
        .try_cast(DateType())
        .alias("transaction_date"),
        F.trim(F.col("settlement_date")).try_cast(DateType()).alias("settlement_date"),
        F.trim(F.col("gross_amount"))
        .try_cast(DecimalType(18, 2))
        .alias("gross_amount"),
        F.trim(F.col("fee_amount")).try_cast(DecimalType(18, 2)).alias("fee_amount"),
        F.trim(F.col("net_settled_amount"))
        .try_cast(DecimalType(18, 2))
        .alias("net_settled_amount"),
        F.trim(F.upper(F.col("settlement_currency")))
        .cast(StringType())
        .alias("settlement_currency"),
        F.trim(F.col("applied_fx_rate"))
        .try_cast(DecimalType(12, 4))
        .alias("applied_fx_rate"),
        F.trim(F.upper(F.col("bank_name")).cast(StringType())).alias("bank_name"),
    ]

    if "_corrupt_record" in df.columns:
        selected_column.append(
            F.trim(F.col("_corrupt_record"))
            .cast(StringType())
            .alias("_corrupt_record"),
        )

    return df.select(*selected_column)
