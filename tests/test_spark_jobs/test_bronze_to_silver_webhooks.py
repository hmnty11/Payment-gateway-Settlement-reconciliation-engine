"""Tests for Bronze to Silver Webhook PySpark transformation job."""

from __future__ import annotations

import json
import os
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark_jobs.bronze_to_silver_webhooks import (
    deduplicate_webhooks,
    flatten_and_cast_webhooks,
    quarantine_invalid_webhooks,
    run_webhooks_bronze_to_silver,
    upsert_webhooks_to_silver_delta,
)

EXPECTED_SILVER_COLUMNS = [
    "event_id",
    "timestamp",
    "environment",
    "log_level",
    "ip_address",
    "user_id",
    "event_status",
    "transaction_id",
    "reference_id",
    "gateway_name",
    "payment_method",
    "amount",
    "currency",
    "status_code",
    "approval_code",
    "trace_id",
]


def _make_raw_row(**overrides: Any) -> dict[str, Any]:
    """Build one raw nested bronze webhook dictionary with optional field overrides."""
    row: dict[str, Any] = {
        "event_id": "evt_001",
        "timestamp": "2026-11-13T10:15:30",
        "environment": "production",
        "log_level": "info",
        "actor": {"ip_address": "192.168.1.1", "user_id": "usr_100"},
        "event": {"status": "success"},
        "transaction": {
            "transaction_id": "trx_12345",
            "reference_id": "ref_98765",
            "gateway_name": "midtrans",
            "payment_method": "bank_transfer",
            "amount": "150000.50",
            "currency": "IDR",
        },
        "payment_gateway_response": {
            "status_code": "200",
            "approval_code": "app_777",
        },
        "trace": {"trace_id": "trc_001"},
    }
    row.update(overrides)
    return row


def _build_raw_df(
    spark: SparkSession,
    rows: list[dict[str, Any]],
    include_corrupt_record: bool = False,
) -> DataFrame:
    """Helper to construct a raw bronze webhook DataFrame with hierarchical JSON schema."""
    schema = [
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

    if include_corrupt_record:
        schema.append(
            StructField("_corrupt_record", StringType(), True),
        )

    return spark.createDataFrame(rows, StructType(schema))


def test_flatten_and_cast_webhooks_happy_path(spark_session: SparkSession):
    """Verify happy path: flattening nested JSON, trimming strings, casing, and type casting."""
    raw_rows = [
        _make_raw_row(
            event_id="  evt_001  ",
            timestamp="2026-11-13T10:15:30",
            environment=" production ",
            log_level=" info ",
            actor={"ip_address": " 192.168.1.1 ", "user_id": " usr_100 "},
            event={"status": " SUCCESS "},
            transaction={
                "transaction_id": " trx_12345 ",
                "reference_id": " ref_98765 ",
                "gateway_name": " midtrans ",
                "payment_method": " bank_transfer ",
                "amount": "150000.50",
                "currency": " idr ",
            },
            payment_gateway_response={
                "status_code": " 200 ",
                "approval_code": " app_777 ",
            },
            trace={"trace_id": " trc_001 "},
        )
    ]

    df = _build_raw_df(spark_session, raw_rows)
    result_df = flatten_and_cast_webhooks(df)

    rows = result_df.collect()
    assert len(rows) == 1
    row = rows[0]

    # Verify trimmed strings and proper casings
    assert row["event_id"] == "evt_001"
    assert row["environment"] == "production"
    assert row["log_level"] == "info"
    assert row["ip_address"] == "192.168.1.1"
    assert row["user_id"] == "usr_100"
    assert row["event_status"] == "success"
    assert row["transaction_id"] == "trx_12345"
    assert row["reference_id"] == "ref_98765"
    assert row["gateway_name"] == "midtrans"
    assert row["payment_method"] == "bank_transfer"
    assert row["currency"] == "IDR"
    assert row["status_code"] == "200"
    assert row["approval_code"] == "app_777"
    assert row["trace_id"] == "trc_001"

    # Verify datatypes
    assert row["amount"] == Decimal("150000.50")
    assert isinstance(row["amount"], Decimal)
    assert row["timestamp"].year == 2026
    assert row["timestamp"].month == 11
    assert row["timestamp"].day == 13


def test_flatten_and_cast_webhooks_schema_datatypes(spark_session: SparkSession):
    """Verify target DataFrame strictly conforms to the expected column datatypes."""
    raw_rows = [
        _make_raw_row(
            event_id="evt_002",
            timestamp="2026-11-13T12:00:00",
            environment="sandbox",
            log_level="warn",
            actor={"ip_address": "10.0.0.1", "user_id": "usr_200"},
            event={"status": "failed"},
            transaction={
                "transaction_id": "trx_67890",
                "reference_id": "ref_11223",
                "gateway_name": "xendit",
                "payment_method": "credit_card",
                "amount": "2500000.00",
                "currency": "USD",
            },
            payment_gateway_response={
                "status_code": "500",
                "approval_code": "app_999",
            },
            trace={"trace_id": "trc_002"},
        )
    ]

    df = _build_raw_df(spark_session, raw_rows)
    result_df = flatten_and_cast_webhooks(df)

    schema_dict = {field.name: field.dataType for field in result_df.schema.fields}

    assert list(schema_dict.keys()) == EXPECTED_SILVER_COLUMNS
    assert schema_dict["event_id"] == StringType()
    assert schema_dict["timestamp"] == TimestampType()
    assert schema_dict["environment"] == StringType()
    assert schema_dict["log_level"] == StringType()
    assert schema_dict["ip_address"] == StringType()
    assert schema_dict["user_id"] == StringType()
    assert schema_dict["event_status"] == StringType()
    assert schema_dict["transaction_id"] == StringType()
    assert schema_dict["reference_id"] == StringType()
    assert schema_dict["gateway_name"] == StringType()
    assert schema_dict["payment_method"] == StringType()
    assert schema_dict["amount"] == DecimalType(18, 2)
    assert schema_dict["currency"] == StringType()
    assert schema_dict["status_code"] == StringType()
    assert schema_dict["approval_code"] == StringType()
    assert schema_dict["trace_id"] == StringType()


def test_flatten_and_cast_webhooks_null_and_boundary_handling(
    spark_session: SparkSession,
):
    """Verify boundary cases: null fields, empty strings, and empty DataFrame."""
    raw_rows = [
        _make_raw_row(
            event_id="evt_boundary",
            timestamp=None,
            environment="   ",
            log_level=None,
            actor={"ip_address": None, "user_id": None},
            event={"status": None},
            transaction={
                "transaction_id": None,
                "reference_id": None,
                "gateway_name": None,
                "payment_method": None,
                "amount": None,
                "currency": None,
            },
            payment_gateway_response={
                "status_code": None,
                "approval_code": None,
            },
            trace={"trace_id": None},
        )
    ]

    df = _build_raw_df(spark_session, raw_rows)
    result_df = flatten_and_cast_webhooks(df)

    row = result_df.collect()[0]

    assert row["timestamp"] is None
    assert row["environment"] == ""
    assert row["log_level"] is None
    assert row["event_status"] is None
    assert row["transaction_id"] is None
    assert row["amount"] is None
    assert row["currency"] is None

    # Empty DataFrame boundary check
    empty_df = _build_raw_df(spark_session, [])
    empty_result = flatten_and_cast_webhooks(empty_df)
    assert empty_result.count() == 0


def test_flatten_and_cast_webhooks_preserves_corrupt_record_when_present(
    spark_session: SparkSession,
):
    """verify if _corrupt_record is exist when anomaly is inside webhooks"""
    normal_rows = [_make_raw_row(event_id="evt_002")]
    corrupt_rows = [
        _make_raw_row(
            _corrupt_record="INVALID_ID",
            event_id="",
        )
    ]

    corrupt_df = _build_raw_df(spark_session, corrupt_rows, True)
    flatten_df = flatten_and_cast_webhooks(corrupt_df)

    assert "_corrupt_record" in flatten_df.columns

    normal_df = _build_raw_df(spark_session, normal_rows, False)
    flatten_df = flatten_and_cast_webhooks(normal_df)

    assert "_corrupt_record" not in flatten_df.columns


def _make_valid_row(**overrides: Any) -> dict[str, Any]:
    """make 1 line for flattened webhooks"""
    rows: dict[str, Any] = {
        "event_id": "evt_001",
        "timestamp": datetime(2026, 1, 1, 1, 1, 1),
        "environment": "production",
        "log_level": "INFO",
        "ip_address": "128.123.81.1",
        "user_id": "user_123456789101",
        "event_status": "success",
        "transaction_id": "trx_12371481498",
        "reference_id": "ref_1231491481",
        "gateway_name": "midtrans",
        "payment_method": "bank_transfer",
        "amount": Decimal(255000),
        "currency": "USD",
        "status_code": "200",
        "approval_code": "APR-219931994",
        "trace_id": "12318412",
    }

    # overide row that inputted in parameter
    rows.update(overrides)

    return rows


def _build_flattened_df(
    spark: SparkSession,
    rows: list[dict[str, Any]],
    include_corrupt_record: bool = False,
) -> DataFrame:
    fields = [
        StructField("event_id", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("environment", StringType(), True),
        StructField("log_level", StringType(), True),
        StructField("ip_address", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_status", StringType(), True),
        StructField("transaction_id", StringType(), True),
        StructField("reference_id", StringType(), True),
        StructField("gateway_name", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("status_code", StringType(), True),
        StructField("approval_code", StringType(), True),
        StructField("trace_id", StringType(), True),
    ]

    if include_corrupt_record:
        fields.append(
            StructField("_corrupt_record", StringType(), True),
        )

    return spark.createDataFrame(rows, StructType(fields))


def test_quarantine_splits_valid_and_corrupt_records(spark_session: SparkSession):
    rows = [_make_valid_row(_corrupt_record="MALFORMED_JSON"), _make_valid_row()]
    df = _build_flattened_df(spark_session, rows, True)

    normal_df, quarantined_df = quarantine_invalid_webhooks(df)
    normal_rows = normal_df.collect()
    q_rows = quarantined_df.collect()

    assert normal_df.columns == EXPECTED_SILVER_COLUMNS
    assert "_corrupt_record" in quarantined_df.columns
    assert "rejection_reason" in quarantined_df.columns
    assert "quarantined_at" in quarantined_df.columns
    assert len(quarantined_df.columns) == 19

    assert len(normal_rows) == 1
    assert len(q_rows) == 1

    assert q_rows[0]["quarantined_at"] is not None
    assert isinstance(q_rows[0]["quarantined_at"], datetime)
    assert q_rows[0]["rejection_reason"] == "MALFORMED_JSON"
    assert normal_rows[0]["event_id"] == "evt_001"


@pytest.mark.parametrize("test_input", [None, "", " "])
def test_quarantine_rejects_missing_and_blank_transaction_id(
    spark_session: SparkSession, test_input
):
    df = _build_flattened_df(
        spark_session, [_make_valid_row(transaction_id=test_input)], True
    )
    valid_df, quarantined_df = quarantine_invalid_webhooks(df)

    q_rows = quarantined_df.collect()
    assert valid_df.count() == 0
    assert len(q_rows) == 1
    assert q_rows[0]["transaction_id"] == test_input
    assert q_rows[0]["rejection_reason"] == "MISSING_TRANSACTION_ID"


@pytest.mark.parametrize(
    "test_input,expected",
    [
        (None, "INVALID_AMOUNT"),
        (Decimal("0.00"), "ZERO_AMOUNT"),
        (Decimal("-50.12"), "MINUS_AMOUNT"),
    ],
)
def test_quarantine_rejects_invalid_zero_and_negative_amounts(
    spark_session: SparkSession, test_input, expected
):
    rows = [
        _make_valid_row(amount=test_input),
        _make_valid_row(amount=Decimal("100.00")),
    ]
    df = _build_flattened_df(spark_session, rows, True)

    valid_df, quarantined_df = quarantine_invalid_webhooks(df)
    v_rows = valid_df.collect()
    q_rows = quarantined_df.collect()

    assert len(v_rows) == 1
    assert len(q_rows) == 1
    assert v_rows[0]["amount"] == Decimal("100.00")
    assert q_rows[0]["amount"] == test_input
    assert q_rows[0]["rejection_reason"] == expected


def test_quarantine_rejects_missing_timestamp(spark_session: SparkSession):
    """Verify rows with null timestamp are quarantined with MISSING_TIMESTAMP."""
    df = _build_flattened_df(spark_session, [_make_valid_row(timestamp=None)], True)
    valid_df, quarantined_df = quarantine_invalid_webhooks(df)

    q_rows = quarantined_df.collect()
    assert valid_df.count() == 0
    assert len(q_rows) == 1
    assert q_rows[0]["timestamp"] is None
    assert q_rows[0]["rejection_reason"] == "MISSING_TIMESTAMP"


@pytest.mark.parametrize("test_input", [None, "", " "])
def test_quarantine_rejects_missing_and_blank_event_id(
    spark_session: SparkSession, test_input
):
    """Verify rows with null or blank event_id are quarantined with INVALID_ID."""
    df = _build_flattened_df(
        spark_session, [_make_valid_row(event_id=test_input)], True
    )
    valid_df, quarantined_df = quarantine_invalid_webhooks(df)

    q_rows = quarantined_df.collect()
    assert valid_df.count() == 0
    assert len(q_rows) == 1
    assert q_rows[0]["event_id"] == test_input
    assert q_rows[0]["rejection_reason"] == "INVALID_ID"


@pytest.mark.parametrize("test_input", [None, "BTC", "", "RUS", " "])
def test_quarantine_rejects_missing_or_unsupported_currency(
    spark_session: SparkSession, test_input
):
    df = _build_flattened_df(
        spark_session, [_make_valid_row(currency=test_input)], True
    )
    _, quarantined_df = quarantine_invalid_webhooks(df)

    q_row = quarantined_df.collect()[0]

    assert q_row["currency"] == test_input
    assert q_row["rejection_reason"] == "INVALID_CURRENCY"


def test_quarantine_combines_multiple_rejection_reasons(spark_session: SparkSession):
    row = [
        _make_valid_row(
            transaction_id=" ",
            amount=None,
            currency="JPY",
            event_id=None,
            timestamp=None,
        )
    ]

    df = _build_flattened_df(spark_session, row, True)
    valid_df, quarantined_df = quarantine_invalid_webhooks(df)
    q_rows = quarantined_df.collect()

    assert valid_df.count() == 0
    assert len(q_rows) == 1
    assert (
        q_rows[0]["rejection_reason"]
        == "MISSING_TRANSACTION_ID; INVALID_AMOUNT; MISSING_TIMESTAMP; INVALID_CURRENCY; INVALID_ID"
    )


def test_quarantine_handles_input_without_corrupt_record_column(
    spark_session: SparkSession,
):
    df = _build_flattened_df(spark_session, [_make_valid_row()], False)

    valid_df, quarantined_df = quarantine_invalid_webhooks(df)

    assert valid_df.columns == EXPECTED_SILVER_COLUMNS
    assert len(quarantined_df.columns) == 18
    assert valid_df.count() == 1
    assert quarantined_df.count() == 0
    assert "_corrupt_record" not in quarantined_df.columns


def test_quarantine_returns_empty_quarantine_when_all_rows_valid(
    spark_session: SparkSession,
):
    rows = [_make_valid_row(), _make_valid_row()]

    df = _build_flattened_df(spark_session, rows)
    valid_df, quarantined_df = quarantine_invalid_webhooks(df)

    assert valid_df.count() == 2
    assert quarantined_df.count() == 0
    assert len(quarantined_df.columns) == 18
    assert "rejection_reason" in quarantined_df.columns
    assert "quarantined_at" in quarantined_df.columns


def test_deduplicate_webhooks_removes_exact_event_id_duplicates(
    spark_session: SparkSession,
):
    rows = [_make_valid_row(event_id="evt_123"), _make_valid_row(event_id="evt_123")]

    df = _build_flattened_df(spark_session, rows)
    result_df = deduplicate_webhooks(df)

    assert result_df.columns == EXPECTED_SILVER_COLUMNS
    assert result_df.count() == 1


def test_deduplicate_webhooks_keeps_latest_status_by_timestamp(
    spark_session: SparkSession,
):
    rows = [
        _make_valid_row(
            event_id="evt_005",
            event_status="failed",
            timestamp=datetime(2026, 12, 1, 10, 5),
        ),
        _make_valid_row(
            event_id="evt_002",
            event_status="pending",
            timestamp=datetime(2026, 12, 1, 10, 0),
        ),
        _make_valid_row(
            event_id="evt_001",
            event_status="success",
            timestamp=datetime(2026, 12, 1, 10, 20),
        ),
    ]

    df = _build_flattened_df(spark_session, rows)
    result_rows = deduplicate_webhooks(df).collect()

    assert len(result_rows) == 1
    assert result_rows[0]["event_status"] == "success"
    assert result_rows[0]["event_id"] == "evt_001"


def test_deduplicate_webhooks_preserves_distinct_transactions(
    spark_session: SparkSession,
):
    rows = [
        _make_valid_row(transaction_id="trx_001", event_id="evt_001"),
        _make_valid_row(transaction_id="trx_002", event_id="evt_002"),
        _make_valid_row(transaction_id="trx_003", event_id="evt_003"),
    ]

    df = _build_flattened_df(spark_session, rows)
    result_df = deduplicate_webhooks(df)
    df_collected = result_df.collect()
    actual_id = {(row["event_id"], row["transaction_id"]) for row in df_collected}

    assert result_df.columns == EXPECTED_SILVER_COLUMNS
    assert len(df_collected) == 3
    assert actual_id == {
        ("evt_001", "trx_001"),
        ("evt_002", "trx_002"),
        ("evt_003", "trx_003"),
    }


def test_deduplicate_webhooks_handles_identical_timestamps_deterministically(
    spark_session: SparkSession,
):
    rows = [_make_valid_row(event_id="evt_001"), _make_valid_row(event_id="evt_002")]

    df = _build_flattened_df(spark_session, rows)
    result_rows = deduplicate_webhooks(df).collect()

    assert len(result_rows) == 1
    assert result_rows[0]["event_id"] == "evt_002"


def test_deduplicate_webhooks_preserves_schema_and_handles_empty_df(
    spark_session: SparkSession,
):
    non_empty_df = _build_flattened_df(spark_session, [_make_valid_row()])
    non_empty_result = deduplicate_webhooks(non_empty_df)
    assert non_empty_result.columns == EXPECTED_SILVER_COLUMNS
    assert "rank" not in non_empty_result.columns

    empty_df = _build_flattened_df(spark_session, [])
    empty_result = deduplicate_webhooks(empty_df)
    assert empty_result.count() == 0
    assert empty_result.columns == EXPECTED_SILVER_COLUMNS
    assert "rank" not in empty_result.columns


def test_upsert_webhooks_creates_new_delta_table_on_initial_load(
    spark_session: SparkSession, tmp_path: Path
):
    """Verify initial upsert creates a Delta table with all rows and 16 contract columns."""
    target_path = str(tmp_path / "silver_webhooks")
    rows = [
        _make_valid_row(event_id="evt_001", transaction_id="trx_001"),
        _make_valid_row(event_id="evt_002", transaction_id="trx_002"),
    ]
    df = _build_flattened_df(spark_session, rows)

    upsert_webhooks_to_silver_delta(spark_session, df, target_path)

    assert DeltaTable.isDeltaTable(spark_session, target_path)
    loaded_df = spark_session.read.format("delta").load(target_path)
    assert loaded_df.columns == EXPECTED_SILVER_COLUMNS
    loaded_rows = loaded_df.collect()
    assert len(loaded_rows) == 2
    assert {r["transaction_id"] for r in loaded_rows} == {"trx_001", "trx_002"}


def test_upsert_webhooks_updates_existing_transaction_with_newer_timestamp(
    spark_session: SparkSession, tmp_path: Path
):
    """Verify Delta MERGE updates an existing transaction when timestamp is newer."""
    target_path = str(tmp_path / "silver_webhooks")
    initial_df = _build_flattened_df(
        spark_session,
        [
            _make_valid_row(
                event_id="evt_001",
                transaction_id="trx_001",
                event_status="pending",
                timestamp=datetime(2026, 12, 1, 10, 0),
            )
        ],
    )
    upsert_webhooks_to_silver_delta(spark_session, initial_df, target_path)

    incremental_df = _build_flattened_df(
        spark_session,
        [
            _make_valid_row(
                event_id="evt_002",
                transaction_id="trx_001",
                event_status="success",
                timestamp=datetime(2026, 12, 1, 10, 15),
            ),
            _make_valid_row(
                event_id="evt_003",
                transaction_id="trx_002",
                event_status="pending",
                timestamp=datetime(2026, 12, 1, 10, 15),
            ),
        ],
    )
    upsert_webhooks_to_silver_delta(spark_session, incremental_df, target_path)

    loaded_rows = spark_session.read.format("delta").load(target_path).collect()
    by_trx = {row["transaction_id"]: row for row in loaded_rows}
    assert len(loaded_rows) == 2
    assert by_trx["trx_001"]["event_status"] == "success"
    assert by_trx["trx_001"]["event_id"] == "evt_002"
    assert by_trx["trx_002"]["event_status"] == "pending"


def test_upsert_webhooks_is_idempotent_on_duplicate_batch_rerun(
    spark_session: SparkSession, tmp_path: Path
):
    """Verify re-running upsert with identical data neither duplicates nor alters rows."""
    target_path = str(tmp_path / "silver_webhooks")
    batch_df = _build_flattened_df(
        spark_session,
        [
            _make_valid_row(event_id="evt_001", transaction_id="trx_001"),
            _make_valid_row(event_id="evt_002", transaction_id="trx_002"),
        ],
    )

    expected_rows = sorted(batch_df.collect(), key=lambda r: r["transaction_id"])

    upsert_webhooks_to_silver_delta(spark_session, batch_df, target_path)
    upsert_webhooks_to_silver_delta(spark_session, batch_df, target_path)

    loaded_rows = spark_session.read.format("delta").load(target_path).collect()
    assert len(loaded_rows) == 2
    assert sorted(loaded_rows, key=lambda r: r["transaction_id"]) == expected_rows


def test_upsert_webhooks_ignores_stale_out_of_order_events(
    spark_session: SparkSession, tmp_path: Path
):
    """Verify late-arriving older events do not overwrite newer state in Delta Silver."""
    target_path = str(tmp_path / "silver_webhooks")
    newer_df = _build_flattened_df(
        spark_session,
        [
            _make_valid_row(
                event_id="evt_002",
                transaction_id="trx_001",
                event_status="success",
                timestamp=datetime(2026, 12, 1, 10, 20),
            )
        ],
    )
    upsert_webhooks_to_silver_delta(spark_session, newer_df, target_path)

    stale_df = _build_flattened_df(
        spark_session,
        [
            _make_valid_row(
                event_id="evt_001",
                transaction_id="trx_001",
                event_status="pending",
                timestamp=datetime(2026, 12, 1, 10, 5),
            )
        ],
    )
    upsert_webhooks_to_silver_delta(spark_session, stale_df, target_path)

    loaded_rows = spark_session.read.format("delta").load(target_path).collect()
    assert len(loaded_rows) == 1
    assert loaded_rows[0]["event_status"] == "success"
    assert loaded_rows[0]["event_id"] == "evt_002"


def test_upsert_webhooks_handles_empty_dataframe_safely(
    spark_session: SparkSession, tmp_path: Path
):
    """Verify empty DataFrame safely initializes an empty Delta table and preserves existing rows."""
    empty_target = str(tmp_path / "silver_empty")
    empty_df = _build_flattened_df(spark_session, [])

    upsert_webhooks_to_silver_delta(spark_session, empty_df, empty_target)
    assert DeltaTable.isDeltaTable(spark_session, empty_target)
    init_loaded = spark_session.read.format("delta").load(empty_target)
    assert init_loaded.count() == 0
    assert init_loaded.columns == EXPECTED_SILVER_COLUMNS

    populated_target = str(tmp_path / "silver_populated")
    initial_df = _build_flattened_df(
        spark_session, [_make_valid_row(event_id="evt_001", transaction_id="trx_001")]
    )
    upsert_webhooks_to_silver_delta(spark_session, initial_df, populated_target)
    upsert_webhooks_to_silver_delta(spark_session, empty_df, populated_target)

    loaded_rows = spark_session.read.format("delta").load(populated_target).collect()
    assert len(loaded_rows) == 1
    assert loaded_rows[0]["transaction_id"] == "trx_001"


def test_run_webhooks_bronze_to_silver_end_to_end_splits_silver_and_quarantine(
    spark_session: SparkSession, tmp_path: Path
):
    bronze_dir = Path(tmp_path / "bronze")
    os.mkdir(bronze_dir)
    silver_dir = str(tmp_path / "silver")
    quarantine_dir = str(tmp_path / "quarantine")
    checkpoint_dir = str(tmp_path / "checkpoint")

    raw_json = [
        _make_raw_row(
            event_id="evt_001",
            timestamp="2026-12-02T10:00:00",
            transaction={
                "transaction_id": "trx_001",
                "reference_id": "ref_98765",
                "gateway_name": "midtrans",
                "payment_method": "bank_transfer",
                "amount": "150000.50",
                "currency": "IDR",
            },
            event={"status": "pending"},
        ),
        _make_raw_row(
            event_id="evt_004",
            timestamp="2026-12-02T10:02:00",
            transaction={
                "transaction_id": "trx_001",
                "reference_id": "ref_98765",
                "gateway_name": "midtrans",
                "payment_method": "bank_transfer",
                "amount": "150000.50",
                "currency": "IDR",
            },
            event={"status": "success"},
        ),
        _make_raw_row(
            event_id="evt_003",
            transaction={
                "transaction_id": "trx_12345",
                "reference_id": "ref_98765",
                "gateway_name": "midtrans",
                "payment_method": "bank_transfer",
                "amount": "150000.50",
                "currency": "BTC",
            },
        ),
    ]

    with open(bronze_dir / "webhooks.json", "w") as f:
        json.dump(raw_json, f)

    run_webhooks_bronze_to_silver(
        spark_session, str(bronze_dir), silver_dir, quarantine_dir, checkpoint_dir
    )

    silver_df = spark_session.read.format("delta").load(silver_dir)
    silver_row = silver_df.collect()[0]

    quarantine_df = spark_session.read.format("delta").load(quarantine_dir)
    q_row = quarantine_df.collect()[0]

    assert len(raw_json) == 3
    assert silver_df.count() == 1
    assert len(silver_df.columns) == 16
    assert silver_row["transaction_id"] == "trx_001"
    assert silver_row["event_status"] == "success"

    assert quarantine_df.count() == 1
    assert q_row["rejection_reason"] == "INVALID_CURRENCY"


def test_run_webhooks_bronze_to_silver_tracks_checkpoint_incrementally(
    spark_session: SparkSession, tmp_path: Path
):
    bronze_dir = Path(tmp_path / "bronze")
    os.mkdir(bronze_dir)
    silver_dir = str(tmp_path / "silver")
    quarantine_dir = str(tmp_path / "quarantine")
    checkpoint_dir = str(tmp_path / "checkpoint")

    batch_1 = [
        _make_raw_row(
            event_id="evt_001",
            timestamp="2026-12-02T10:02:00",
            transaction={
                "transaction_id": "trx_001",
                "reference_id": "ref_0001",
                "gateway_name": "midtrans",
                "payment_method": "bank_transfer",
                "amount": "150000.50",
                "currency": "IDR",
            },
            event={"status": "success"},
        )
    ]

    batch_2 = [
        _make_raw_row(
            event_id="evt_002",
            timestamp="2026-12-03T10:00:00",
            transaction={
                "transaction_id": "trx_002",
                "reference_id": "ref_00002",
                "gateway_name": "midtrans",
                "payment_method": "bank_transfer",
                "amount": "150000.50",
                "currency": "IDR",
            },
            event={"status": "success"},
        )
    ]

    # inserting batch 1 into folder
    with open(bronze_dir / "webhooks_1.json", "w") as f:
        json.dump(batch_1, f)

    run_webhooks_bronze_to_silver(
        spark_session, str(bronze_dir), silver_dir, quarantine_dir, checkpoint_dir
    )

    # inserting batch 2 into folder
    with open(bronze_dir / "webhooks_2.json", "w") as f:
        json.dump(batch_2, f)

    run_webhooks_bronze_to_silver(
        spark_session, str(bronze_dir), silver_dir, quarantine_dir, checkpoint_dir
    )

    silver_df = spark_session.read.format("delta").load(silver_dir)
    actual_id = {
        (row["transaction_id"], row["event_id"]) for row in silver_df.collect()
    }

    assert silver_df.count() == 2
    assert len(silver_df.columns) == 16
    assert actual_id == {("trx_001", "evt_001"), ("trx_002", "evt_002")}

    assert (Path(checkpoint_dir) / "commits").exists()
    assert (Path(checkpoint_dir) / "sources/").exists()
    assert (Path(checkpoint_dir) / "offsets").exists()
    assert (Path(checkpoint_dir) / "metadata").exists()


def test_run_webhooks_bronze_to_silver_handles_corrupt_json_file_to_quarantine(
    spark_session: SparkSession, tmp_path: Path
):

    bronze_dir = Path(tmp_path / "bronze")
    os.mkdir(bronze_dir)
    silver_dir = str(tmp_path / "silver")
    quarantine_dir = str(tmp_path / "quarantine")
    checkpoint_dir = str(tmp_path / "checkpoint")

    with open(bronze_dir / "webhook.json", "w") as f:
        f.write(
            'event_id=123,timestamp=11, transaction={"transaction_id": trx_001, "reference_id": "error","gateway_name": "midtrans","payment_method": "bank_transfer","amount": "150000.50","currency": "IDR",},event={"status": "pending"}'
        )

    run_webhooks_bronze_to_silver(
        spark_session, str(bronze_dir), silver_dir, quarantine_dir, checkpoint_dir
    )

    silver_df = spark_session.read.format("delta").load(silver_dir)
    quarantine_df = spark_session.read.format("delta").load(quarantine_dir)
    q_row = quarantine_df.collect()[0]

    assert silver_df.count() == 0
    assert quarantine_df.count() == 1
    assert "MALFORMED_JSON" in q_row["rejection_reason"]


def test_run_webhooks_bronze_to_silver_applies_custom_watermark_and_preserves_latest_state(
    spark_session: SparkSession, tmp_path: Path
):
    bronze_dir = Path(tmp_path / "bronze")
    os.mkdir(bronze_dir)
    silver_dir = str(tmp_path / "silver")
    quarantine_dir = str(tmp_path / "quarantine")
    checkpoint_dir = str(tmp_path / "checkpoint")

    batch_1 = [
        _make_raw_row(
            event_id="evt_001",
            timestamp="2026-12-03T10:30:00",
            transaction={
                "transaction_id": "trx_001",
                "reference_id": "ref_00002",
                "gateway_name": "midtrans",
                "payment_method": "bank_transfer",
                "amount": "150000.50",
                "currency": "IDR",
            },
            event={"status": "success"},
        )
    ]

    with open(bronze_dir / "batch_1.json", "w") as f:
        json.dump(batch_1, f)

    run_webhooks_bronze_to_silver(
        spark_session,
        str(bronze_dir),
        silver_dir,
        quarantine_dir,
        checkpoint_dir,
        "15 minutes",
    )

    batch_2 = [
        _make_raw_row(
            event_id="evt_001",
            timestamp="2026-12-03T10:05:00",
            transaction={
                "transaction_id": "trx_001",
                "reference_id": "ref_00002",
                "gateway_name": "midtrans",
                "payment_method": "bank_transfer",
                "amount": "150000.50",
                "currency": "IDR",
            },
            event={"status": "pending"},
        )
    ]

    with open(bronze_dir / "batch_2.json", "w") as f:
        json.dump(batch_2, f)

    run_webhooks_bronze_to_silver(
        spark_session,
        str(bronze_dir),
        silver_dir,
        quarantine_dir,
        checkpoint_dir,
        "15 minutes",
    )

    silver_df = spark_session.read.format("delta").load(silver_dir)
    s_row = silver_df.collect()[0]

    assert silver_df.count() == 1
    assert s_row["event_status"] == "success"
