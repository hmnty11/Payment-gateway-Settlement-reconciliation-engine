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


def quarantine_invalid_settlements(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Pisahkan baris mutasi bank yang valid dari baris cacat ke karantina (DLQ).

    Parameters
    ----------
    df : DataFrame
        DataFrame hasil pembersihan dan konversi tipe dari
        ``cast_and_clean_settlements``.

    Returns
    -------
    tuple[DataFrame, DataFrame]
        Pasangan ``(valid_df, quarantined_df)`` dengan 10 kolom kontrak pada
        ``valid_df`` dan kolom tambahan ``rejection_reason`` serta
        ``quarantined_at`` pada ``quarantined_df``.
    """
    rules = [
        F.when(
            F.col("settlement_id").isNull() | (F.trim(F.col("settlement_id")) == ""),
            F.lit("MISSING_SETTLEMENT_ID"),
        ),
        F.when(
            F.col("transaction_id").isNull() | (F.trim(F.col("transaction_id")) == ""),
            F.lit("MISSING_TRANSACTION_ID"),
        ),
        F.when(
            F.col("transaction_date").isNull()
            | F.col("settlement_date").isNull()
            | (F.col("settlement_date") < F.col("transaction_date")),
            F.lit("INVALID_DATE"),
        ),
        F.when(
            F.col("gross_amount").isNull()
            | F.col("fee_amount").isNull()
            | F.col("net_settled_amount").isNull(),
            F.lit("INVALID_AMOUNT"),
        ),
        F.when(
            (F.col("gross_amount") <= 0)
            | (F.col("fee_amount") < 0)
            | (F.col("net_settled_amount") <= 0),
            F.lit("NEGATIVE_AMOUNT"),
        ),
        F.when(
            F.col("net_settled_amount")
            != (F.col("gross_amount") - F.col("fee_amount")),
            F.lit("NET_AMOUNT_MISMATCH"),
        ),
        F.when(
            F.col("settlement_currency").isNull()
            | ~F.col("settlement_currency").isin(*SUPPORTED_CURRENCIES),
            F.lit("INVALID_CURRENCY"),
        ),
        F.when(
            F.col("applied_fx_rate").isNull() | (F.col("applied_fx_rate") <= 0),
            F.lit("INVALID_FX_RATE"),
        ),
    ]

    if "_corrupt_record" in df.columns:
        rules.insert(
            0,
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("MALFORMED_CSV")),
        )

    evaluated_df = df.withColumn("rejection_reason", F.concat_ws("; ", *rules))

    valid_df = evaluated_df.filter(F.col("rejection_reason") == "").drop(
        "_corrupt_record",
        "rejection_reason",
    )
    quarantined_df = evaluated_df.filter(F.col("rejection_reason") != "").withColumn(
        "quarantined_at", F.current_timestamp()
    )

    return valid_df, quarantined_df
