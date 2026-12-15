"""Bronze-to-Silver PySpark transformations and streaming runner for bank settlement CSVs."""

from __future__ import annotations

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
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
    """
    Trim string fields and cast raw bank settlement columns to target Silver types.

    Applies `try_cast` for date, decimal, and FX rate columns so malformed values
    become `NULL` for downstream DLQ quarantine instead of failing the batch, while
    normalizing `settlement_currency` and `bank_name` to uppercase. Preserves
    `_corrupt_record` when present.

    Parameters
    ----------
    df : DataFrame
        Raw Bronze bank settlement DataFrame read from CSV.

    Returns
    -------
    DataFrame
        Cleaned DataFrame with standardized Silver settlement column types.
    """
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
    """
    Separate valid bank settlement rows from invalid records routed to the DLQ.

    Parameters
    ----------
    df : DataFrame
        Cleaned and type-cast DataFrame produced by ``cast_and_clean_settlements``.

    Returns
    -------
    tuple[DataFrame, DataFrame]
        Pair of ``(valid_df, quarantined_df)``, where ``valid_df`` retains the
        10 canonical contract columns and ``quarantined_df`` appends
        ``rejection_reason`` and ``quarantined_at``.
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


def deduplicate_settlements(df: DataFrame) -> DataFrame:
    """
    Remove duplicate bank settlement rows and resolve latest state per transaction.

    First drops exact duplicate records by `settlement_id`, then partitions by
    `transaction_id` ordered by `settlement_date` descending and `settlement_id`
    descending to retain only the most recent settlement per transaction.

    Parameters
    ----------
    df : DataFrame
        Validated Silver bank settlement DataFrame.

    Returns
    -------
    DataFrame
        Deduplicated DataFrame containing at most one latest settlement row per
        `transaction_id` with helper ranking columns removed.
    """

    # drop exact duplicates
    df = df.drop_duplicates(["settlement_id"])

    # declare window spec
    window_spec = Window.partitionBy("transaction_id").orderBy(
        F.col("settlement_date").desc(), F.col("settlement_id").desc()
    )

    # add column for row number over window spec and drop after filtered
    df = df.withColumn("rn", F.row_number().over(window_spec))
    df = df.filter(df.rn == 1).drop("rn")

    return df


def upsert_settlements_to_silver_delta(
    spark_session: SparkSession, df: DataFrame, target_path: str
) -> None:
    """
    Idempotently upsert deduplicated bank settlements into a Silver Delta table.

    Initializes the Delta table on first write. On subsequent writes, merges on
    ``transaction_id`` and updates existing rows only when
    ``source.settlement_date >= target.settlement_date`` so stale batches never
    overwrite newer settlements.

    Parameters
    ----------
    spark_session : SparkSession
        Active SparkSession configured with Delta Lake extensions.
    df : DataFrame
        Deduplicated valid Silver settlement DataFrame.
    target_path : str
        Destination Delta table path (MinIO ``s3a://`` URI or Unity Catalog Volume).
    """
    if df.isEmpty():
        return

    if not DeltaTable.isDeltaTable(spark_session, target_path):
        df.write.format("delta").mode("overwrite").save(target_path)

    else:
        DeltaTable.forPath(spark_session, target_path).alias("target").merge(
            df.alias("source"), "target.transaction_id = source.transaction_id"
        ).whenMatchedUpdateAll(
            condition="source.settlement_date>=target.settlement_date"
        ).whenNotMatchedInsertAll().execute()


def run_settlements_bronze_to_silver(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    checkpoint_path: str,
) -> None:
    """
    Execute the Bronze-to-Silver Structured Streaming pipeline for bank settlements.

    Reads Bronze CSV files with ``PERMISSIVE`` corrupt-record capture, cleans and
    casts columns, routes invalid rows to the Delta quarantine table, deduplicates
    valid settlements, and performs an idempotent Delta ``MERGE INTO`` upsert
    using ``availableNow=True`` incremental checkpointing.

    Parameters
    ----------
    spark : SparkSession
        Active SparkSession configured with Delta Lake and storage credentials.
    bronze_path : str
        Source directory containing raw Bronze bank settlement CSV files.
    silver_path : str
        Destination path for the Silver Delta table.
    quarantine_path : str
        Destination path for the Dead-Letter Queue (DLQ) Delta table.
    checkpoint_path : str
        Streaming checkpoint directory tracking processed Bronze files.
    """
    # read stream in bronze path
    raw_stream_df = spark.readStream.csv(
        bronze_path,
        BRONZE_SETTLEMENT_SCHEMA,
        header=True,
        mode="PERMISSIVE",
        columnNameOfCorruptRecord="_corrupt_record",
    )

    # transformation and standarization
    def _process_batch(batch_df: DataFrame, batch_id: int) -> None:
        """Transform, quarantine, deduplicate, and upsert a single micro-batch."""
        clean_df = cast_and_clean_settlements(batch_df)  # cast and clean data
        valid_df, quarantine_df = quarantine_invalid_settlements(clean_df)

        if not quarantine_df.isEmpty():
            quarantine_df.write.format("delta").mode("append").save(
                quarantine_path
            )  # insert quarantine df into delta quarantine table

        # deduplicate
        dedup_df = deduplicate_settlements(valid_df)

        # upsert and write into delta tables
        upsert_settlements_to_silver_delta(spark, dedup_df, silver_path)

    # run write stream
    raw_stream_df.writeStream.foreachBatch(_process_batch).option(
        "checkpointLocation", checkpoint_path
    ).trigger(availableNow=True).start().awaitTermination()
