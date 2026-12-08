"""Bronze to Silver PySpark processing pipeline for payment gateway webhooks."""

from __future__ import annotations

import pyspark.sql.functions as F
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

from payment_recon.config import BRONZE_WEBHOOKS_PATH, ENV_MODE
from payment_recon.spark_session import get_spark_session

SUPPORTED_CURRENCIES: tuple[str, ...] = ("IDR", "USD", "SGD", "EUR")


def flatten_and_cast_webhooks(df: DataFrame) -> DataFrame:
    """
    Flatten nested webhook JSON structures and cast columns to target types.

    Parameters
    ----------
    df : DataFrame
        Raw Bronze DataFrame containing hierarchical webhook JSON columns.

    Returns
    -------
    DataFrame
        Flattened DataFrame conforming to the Silver Webhook Data Contract.
    """
    selected_columns = [
        F.trim(F.col("event_id")).cast(StringType()).alias("event_id"),
        F.trim(F.col("timestamp")).cast(TimestampType()).alias("timestamp"),
        F.trim(F.col("environment")).cast(StringType()).alias("environment"),
        F.trim(F.col("log_level")).cast(StringType()).alias("log_level"),
        F.trim(F.col("actor.ip_address")).cast(StringType()).alias("ip_address"),
        F.trim(F.col("actor.user_id")).cast(StringType()).alias("user_id"),
        F.lower(F.trim(F.col("event.status"))).cast(StringType()).alias("event_status"),
        F.trim(F.col("transaction.transaction_id"))
        .cast(StringType())
        .alias("transaction_id"),
        F.trim(F.col("transaction.reference_id"))
        .cast(StringType())
        .alias("reference_id"),
        F.trim(F.col("transaction.gateway_name"))
        .cast(StringType())
        .alias("gateway_name"),
        F.trim(F.col("transaction.payment_method"))
        .cast(StringType())
        .alias("payment_method"),
        F.col("transaction.amount").cast(DecimalType(18, 2)).alias("amount"),
        F.upper(F.trim(F.col("transaction.currency")))
        .cast(StringType())
        .alias("currency"),
        F.trim(F.col("payment_gateway_response.status_code"))
        .cast(StringType())
        .alias("status_code"),
        F.trim(F.col("payment_gateway_response.approval_code"))
        .cast(StringType())
        .alias("approval_code"),
        F.trim(F.col("trace.trace_id")).cast(StringType()).alias("trace_id"),
    ]

    if "_corrupt_record" in df.columns:
        selected_columns.append(
            F.trim(F.col("_corrupt_record")).cast(StringType()).alias("_corrupt_record")
        )

    return df.select(*selected_columns)


def quarantine_invalid_webhooks(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Validate flattened webhook records and split invalid rows into quarantine.

    Applies technical validation rules (`MISSING_TRANSACTION_ID`,
    `INVALID_AMOUNT`, `ZERO_AMOUNT`, `MINUS_AMOUNT`, `MISSING_TIMESTAMP`,
    `INVALID_CURRENCY`, `INVALID_ID`, and `MALFORMED_JSON` when
    `_corrupt_record` is present). Valid rows have helper columns removed,
    while quarantined rows retain `rejection_reason` and receive a
    `quarantined_at` timestamp.

    Parameters
    ----------
    df : DataFrame
        Flattened Silver webhook DataFrame to validate.

    Returns
    -------
    tuple[DataFrame, DataFrame]
        A tuple of `(valid_df, quarantined_df)` where `valid_df` contains rows
        passing all checks and `quarantined_df` contains rejected rows with
        `rejection_reason` and `quarantined_at` columns.
    """

    # checker rule
    check_corrupt = F.when(
        F.col("_corrupt_record").isNotNull(), F.lit("MALFORMED_JSON")
    )
    check_transaction_id = F.when(
        (F.col("transaction_id").isNull()) | (F.trim(F.col("transaction_id")) == ""),
        F.lit("MISSING_TRANSACTION_ID"),
    )
    check_amount = (
        F.when(F.col("amount").isNull(), F.lit("INVALID_AMOUNT"))
        .when(F.col("amount") == 0, F.lit("ZERO_AMOUNT"))
        .when(F.col("amount") < 0, F.lit("MINUS_AMOUNT"))
    )
    check_time = F.when(F.col("timestamp").isNull(), F.lit("MISSING_TIMESTAMP"))
    check_currency = F.when(
        (F.col("currency").isNull()) | (~F.col("currency").isin(*SUPPORTED_CURRENCIES)),
        F.lit("INVALID_CURRENCY"),
    )

    check_event_id = F.when(
        (F.col("event_id").isNull()) | (F.trim(F.col("event_id")) == ""),
        F.lit("INVALID_ID"),
    )

    rule_list = [
        check_transaction_id,
        check_amount,
        check_time,
        check_currency,
        check_event_id,
    ]

    if "_corrupt_record" in df.columns:
        rule_list.append(check_corrupt)

    # insert reason for rejection column into df
    df = df.withColumn("rejection_reason", F.concat_ws("; ", *rule_list))

    # spliting up valid_df and quarantined_df
    valid_df = df.filter(df.rejection_reason == "")
    quarantined_df = df.filter(df.rejection_reason != "")

    # cleaning up and tidying
    valid_df = valid_df.drop("_corrupt_record", "rejection_reason")

    # quarantined dataframe
    quarantined_df = quarantined_df.withColumn("quarantined_at", F.current_timestamp())
    return valid_df, quarantined_df


def deduplicate_webhooks(df: DataFrame) -> DataFrame:
    """
    Eliminate exact duplicate deliveries and resolve transaction state evolution.

    First drops exact duplicate records by `event_id`, then partitions by
    `transaction_id` ordered by `timestamp` descending and `event_id`
    descending to retain only the latest state per transaction.

    Parameters
    ----------
    df : DataFrame
        Validated Silver webhook DataFrame.

    Returns
    -------
    DataFrame
        Deduplicated DataFrame containing at most one latest row per
        `transaction_id` with the original Silver schema preserved.
    """
    # dedupplicate df(exact duplicate event_id)
    df = df.drop_duplicates(["event_id"])

    # state evolution(pending -> success)
    window_spec = Window.partitionBy("transaction_id").orderBy(
        F.col("timestamp").desc(), F.col("event_id").desc()
    )
    # add column rank base on row dan over the window_spec
    df = df.withColumn("rank", F.row_number().over(window_spec))
    df = df.filter(df.rank == 1).drop("rank")

    return df


def upsert_webhooks_to_silver_delta(
    spark_session: SparkSession, df: DataFrame, target_path: str
) -> None:
    """
    Upsert deduplicated webhook records into the Silver Delta Lake table.

    Creates a new Delta table at `target_path` if one does not already exist.
    Otherwise, merges `df` into the existing table on `transaction_id`,
    updating matched records only when `source.timestamp >= target.timestamp`
    and inserting new records when unmatched.

    Parameters
    ----------
    spark_session : SparkSession
        Active Spark session used to inspect and merge the Delta table.
    df : DataFrame
        Deduplicated Silver webhook DataFrame.
    target_path : str
        Destination path of the Silver Delta Lake table.

    Returns
    -------
    None
    """

    if not DeltaTable.isDeltaTable(spark_session, target_path):
        df.write.format("delta").mode("overwrite").save(target_path)
    else:
        DeltaTable.forPath(spark_session, target_path).alias("target").merge(
            df.alias("source"), "target.transaction_id = source.transaction_id"
        ).whenMatchedUpdateAll(
            "source.timestamp >= target.timestamp"
        ).whenNotMatchedInsertAll().execute()


BRONZE_WEBHOOK_SCHEMA = StructType(
    [
        StructField("_corrupt_record", StringType(), True),
        StructField("event_id", StringType(), True),
        StructField("timestamp", StringType(), True),
        StructField("environment", StringType(), True),
        StructField("log_level", StringType(), True),
        StructField(
            "actor",
            StructType(
                [
                    StructField("ip_address", StringType(), True),
                    StructField("user_id", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "event",
            StructType(
                [
                    StructField("status", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "transaction",
            StructType(
                [
                    StructField("transaction_id", StringType(), True),
                    StructField("reference_id", StringType(), True),
                    StructField("gateway_name", StringType(), True),
                    StructField("payment_method", StringType(), True),
                    StructField("amount", StringType(), True),
                    StructField("currency", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "payment_gateway_response",
            StructType(
                [
                    StructField("status_code", StringType(), True),
                    StructField("approval_code", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "trace",
            StructType(
                [
                    StructField("trace_id", StringType(), True),
                ]
            ),
            True,
        ),
    ]
)


def run_webhooks_bronze_to_silver(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    quarantine_path: str,
    checkpoint_path: str,
    watermark_delay: str = "1 hour",
) -> None:
    """
    Orchestrate Bronze-to-Silver webhook streaming pipeline with checkpointing.

    Reads raw JSON webhook files as a Spark Structured Stream using
    `BRONZE_WEBHOOK_SCHEMA`, flattens and casts columns, applies event-time
    watermarking, routes invalid rows to `quarantine_path`, deduplicates valid
    rows, and upserts them idempotently into the Silver Delta table at
    `silver_path` using `trigger(availableNow=True)`.

    Parameters
    ----------
    spark : SparkSession
        Active Spark session configured with Delta Lake extensions.
    bronze_path : str
        Source directory path containing raw Bronze JSON webhook files.
    silver_path : str
        Destination path for the Silver Delta Lake table.
    quarantine_path : str
        Destination Delta Lake path for DLQ quarantined webhook records.
    checkpoint_path : str
        Structured Streaming checkpoint directory path for fault-tolerant state.
    watermark_delay : str, default="1 hour"
        Late-arrival tolerance window applied to the `timestamp` column.

    Returns
    -------
    None
    """
    # stream read on json using schema
    raw_stream_df = spark.readStream.json(
        path=bronze_path,
        schema=BRONZE_WEBHOOK_SCHEMA,
        multiLine=True,
        recursiveFileLookup=True,
        mode="PERMISSIVE",
    )

    # transformation and watermarking
    flattened_df = flatten_and_cast_webhooks(raw_stream_df)
    watermark_df = flattened_df.withWatermark("timestamp", watermark_delay)

    # micro batch exceution
    def _process_batch(batch_df: DataFrame, batch_id: int):

        normal_df, quarantine_df = quarantine_invalid_webhooks(batch_df)

        if not quarantine_df.isEmpty():
            quarantine_df.write.format("delta").mode("append").save(quarantine_path)

        dedup_df = deduplicate_webhooks(normal_df)

        upsert_webhooks_to_silver_delta(spark, dedup_df, silver_path)

    # run stream
    watermark_df.writeStream.foreachBatch(_process_batch).option(
        "checkpointLocation",
        checkpoint_path,
    ).trigger(availableNow=True).start().awaitTermination()


if __name__ == "__main__":
    spark = get_spark_session(ENV_MODE)
    raw_df = spark.read.json(
        BRONZE_WEBHOOKS_PATH, multiLine=True, recursiveFileLookup=True
    )

    print("SEBELUM (Raw Schema):")
    raw_df.printSchema()

    flattened_df = flatten_and_cast_webhooks(raw_df)

    print("SESUDAH (Flattened & Typed Schema):")
    flattened_df.printSchema()
    flattened_df.show(5, truncate=False)

    spark.stop()
