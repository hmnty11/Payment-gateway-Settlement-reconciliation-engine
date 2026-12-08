from __future__ import annotations

import csv
import os
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DateType, DecimalType, StringType, StructField, StructType

from spark_jobs.bronze_to_silver_settlements import (
    cast_and_clean_settlements,
    deduplicate_settlements,
    quarantine_invalid_settlements,
    run_settlements_bronze_to_silver,
    upsert_settlements_to_silver_delta,
)


def _make_raw_settlement_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "settlement_id": "set_120312",
        "transaction_id": "trx_001",
        "transaction_date": "2026-12-01",
        "settlement_date": "2026-12-05",
        "gross_amount": "250000.00",
        "fee_amount": "10000.00",
        "net_settled_amount": "240000.00",
        "settlement_currency": "IDR",
        "applied_fx_rate": "3.1245",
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


EXPECTED_SETTLEMENT_COLUMNS = [
    "settlement_id",
    "transaction_id",
    "transaction_date",
    "settlement_date",
    "gross_amount",
    "fee_amount",
    "net_settled_amount",
    "settlement_currency",
    "applied_fx_rate",
    "bank_name",
]


def test_cast_and_clean_settlements_schema_and_null_boundary(
    spark_session: SparkSession,
):
    row = [
        _make_raw_settlement_row(
            transaction_date=None,
            net_settled_amount=" ",
            settlement_date="date",
            gross_amount=" abc",
        )
    ]
    empty = []
    df = _build_raw_settlement_df(spark_session, row)
    empty_df = _build_raw_settlement_df(spark_session, empty)

    clean_df = cast_and_clean_settlements(df)
    empty_df = cast_and_clean_settlements(empty_df)

    schema_dict = {field.name: field.dataType for field in clean_df.schema.fields}
    row_df = clean_df.collect()[0]

    assert list(schema_dict.keys()) == EXPECTED_SETTLEMENT_COLUMNS
    assert schema_dict["settlement_id"] == StringType()
    assert schema_dict["transaction_id"] == StringType()
    assert schema_dict["transaction_date"] == DateType()
    assert schema_dict["settlement_date"] == DateType()
    assert schema_dict["gross_amount"] == DecimalType(18, 2)
    assert schema_dict["fee_amount"] == DecimalType(18, 2)
    assert schema_dict["net_settled_amount"] == DecimalType(18, 2)
    assert schema_dict["settlement_currency"] == StringType()
    assert schema_dict["applied_fx_rate"] == DecimalType(12, 4)
    assert schema_dict["bank_name"] == StringType()

    assert empty_df.count() == 0
    assert row_df["transaction_date"] is None
    assert row_df["net_settled_amount"] is None
    assert row_df["settlement_date"] is None
    assert row_df["gross_amount"] is None


def test_cast_and_clean_settlements_preserves_corrupt_record_when_present(
    spark_session: SparkSession,
):
    row = [_make_raw_settlement_row()]

    include_df = _build_raw_settlement_df(spark_session, row, True)
    include_df = cast_and_clean_settlements(include_df)
    not_include_df = _build_raw_settlement_df(spark_session, row, False)
    not_include_df = cast_and_clean_settlements(not_include_df)

    assert "_corrupt_record" in include_df.columns
    assert "_corrupt_record" not in not_include_df.columns


def _make_valid_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "settlement_id": "set_120312",
        "transaction_id": "trx_001",
        "transaction_date": date(2026, 12, 1),
        "settlement_date": date(2026, 12, 5),
        "gross_amount": Decimal(250000),
        "fee_amount": Decimal(10000),
        "net_settled_amount": Decimal(240000),
        "settlement_currency": "IDR",
        "applied_fx_rate": Decimal("3.1245"),
        "bank_name": "BCA",
    }

    row.update(overrides)
    return row


def _build_valid_settlement_df(
    spark_session: SparkSession, row, include_corrupt_record: bool = False
) -> DataFrame:
    schema = [
        StructField("settlement_id", StringType(), True),
        StructField("transaction_id", StringType(), True),
        StructField("transaction_date", DateType(), True),
        StructField("settlement_date", DateType(), True),
        StructField("gross_amount", DecimalType(18, 2), True),
        StructField("fee_amount", DecimalType(18, 2), True),
        StructField("net_settled_amount", DecimalType(18, 2), True),
        StructField("settlement_currency", StringType(), True),
        StructField("applied_fx_rate", DecimalType(12, 4), True),
        StructField("bank_name", StringType(), True),
    ]
    if include_corrupt_record:
        schema.append(StructField("_corrupt_record", StringType(), True))

    return spark_session.createDataFrame(row, StructType(schema))


def test_quarantine_invalid_settlements_separates_valid_and_malformed_csv(
    spark_session: SparkSession,
):
    row = [
        _make_valid_row(fee_amount=Decimal("0.00"), net_settled_amount=Decimal(250000))
    ]
    row.append(_make_valid_row(_corrupt_record="set999"))

    df = _build_valid_settlement_df(spark_session, row, True)
    valid_df, quarantine_df = quarantine_invalid_settlements(df)

    q_row = quarantine_df.collect()[0]

    assert valid_df.count() == 1
    assert len(valid_df.columns) == 10
    assert "rejection_reason" not in valid_df.columns
    assert "_corrupt_record" not in valid_df.columns
    assert "quarantined_at" not in valid_df.columns

    assert quarantine_df.count() == 1
    assert q_row["rejection_reason"] == "MALFORMED_CSV"
    assert q_row["quarantined_at"] is not None


@pytest.mark.parametrize("test_input", [None, " "])
def test_quarantine_invalid_settlements_rejects_missing_ids(
    spark_session: SparkSession, test_input
):
    row = [_make_valid_row(settlement_id=test_input, transaction_id=test_input)]
    df = _build_valid_settlement_df(spark_session, row)
    valid_df, quarantine_df = quarantine_invalid_settlements(df)

    q_row = quarantine_df.collect()[0]
    assert valid_df.count() == 0
    assert quarantine_df.count() == 1
    assert len(quarantine_df.columns) == 12
    assert q_row["rejection_reason"] == "MISSING_SETTLEMENT_ID; MISSING_TRANSACTION_ID"


@pytest.mark.parametrize(
    "date1,date2,",
    [(None, None), (date(2026, 12, 2), date(2026, 12, 6))],
)
def test_quarantine_invalid_settlements_rejects_invalid_dates(
    spark_session: SparkSession, date1, date2
):
    row = [_make_valid_row(settlement_date=date1, transaction_date=date2)]
    df = _build_valid_settlement_df(spark_session, row)
    _, quarantine_df = quarantine_invalid_settlements(df)
    q_row = quarantine_df.collect()[0]

    assert q_row["rejection_reason"] == "INVALID_DATE"


@pytest.mark.parametrize(
    "input,input2,expected",
    [
        (None, None, "INVALID_AMOUNT"),
        (Decimal(-200), Decimal(0), "NEGATIVE_AMOUNT; NET_AMOUNT_MISMATCH"),
        (Decimal(300000), Decimal(20000), "NET_AMOUNT_MISMATCH"),
    ],
)
def test_quarantine_invalid_settlements_rejects_invalid_or_mismatched_amounts(
    spark_session: SparkSession, input, input2, expected
):
    row = [
        _make_valid_row(
            gross_amount=input,
            fee_amount=input2,
        )
    ]
    df = _build_valid_settlement_df(spark_session, row)
    _, quarantine_df = quarantine_invalid_settlements(df)
    q_row = quarantine_df.collect()[0]

    assert quarantine_df.count() == 1
    assert q_row["rejection_reason"] == expected


@pytest.mark.parametrize(
    "test_input,expected",
    [
        ("JPY", "INVALID_CURRENCY; INVALID_FX_RATE"),
        (None, "INVALID_CURRENCY; INVALID_FX_RATE"),
    ],
)
def test_quarantine_invalid_settlements_rejects_invalid_currency_and_fx_rate(
    spark_session: SparkSession, test_input, expected
):
    row = [
        _make_valid_row(
            settlement_currency=test_input, applied_fx_rate=Decimal("-12.2230")
        )
    ]
    df = _build_valid_settlement_df(spark_session, row)
    _, quarantine_df = quarantine_invalid_settlements(df)

    q_row = quarantine_df.collect()[0]

    assert quarantine_df.count() == 1
    assert q_row["rejection_reason"] == expected


def test_quarantine_invalid_settlements_combines_multiple_reasons_and_handles_no_corrupt_column(
    spark_session: SparkSession,
) -> None:

    row = [_make_valid_row(settlement_id=None, settlement_currency="JPY")]
    df = _build_valid_settlement_df(spark_session, row, include_corrupt_record=False)
    valid_df, quarantine_df = quarantine_invalid_settlements(df)

    assert valid_df.count() == 0
    assert len(valid_df.columns) == 10
    assert quarantine_df.count() == 1
    assert len(quarantine_df.columns) == 12
    assert (
        quarantine_df.collect()[0]["rejection_reason"]
        == "MISSING_SETTLEMENT_ID; INVALID_CURRENCY"
    )

    empty_df = _build_valid_settlement_df(
        spark_session, [], include_corrupt_record=False
    )
    empty_valid_df, empty_quarantine_df = quarantine_invalid_settlements(empty_df)

    assert empty_valid_df.count() == 0
    assert len(empty_valid_df.columns) == 10
    assert empty_quarantine_df.count() == 0
    assert len(empty_quarantine_df.columns) == 12


def test_deduplicate_settlements_removes_exact_duplicate_settlement_id(
    spark_session: SparkSession,
):
    rows = [_make_valid_row()]
    rows.append(_make_valid_row())

    df = _build_valid_settlement_df(spark_session, rows)
    df = deduplicate_settlements(df)

    assert len(df.columns) == 10
    assert df.count() == 1


@pytest.mark.parametrize(
    "test_input,expected",
    [(date(2026, 12, 2), "set_523241"), (date(2026, 12, 12), "set_12341")],
)
def test_deduplicate_settlements_keeps_latest_settlement_per_transaction_id(
    spark_session: SparkSession, test_input, expected
):
    rows = [
        _make_valid_row(settlement_id="set_523241", settlement_date=date(2026, 12, 2))
    ]
    rows.append(_make_valid_row(settlement_id="set_12341", settlement_date=test_input))

    df = _build_valid_settlement_df(spark_session, rows)
    df = deduplicate_settlements(df)
    df_row = df.collect()[0]

    assert df.count() == 1
    assert df_row["settlement_id"] == expected


def test_deduplicate_settlements_preserves_schema_and_empty_dataframe(
    spark_session: SparkSession,
):
    df = _build_valid_settlement_df(spark_session, [])
    df = deduplicate_settlements(df)

    assert df.count() == 0
    assert len(df.columns) == 10
    assert df.columns == EXPECTED_SETTLEMENT_COLUMNS


def test_upsert_settlements_to_silver_delta_creates_initial_table(
    spark_session: SparkSession, tmp_path: Path
):
    target_path = str(tmp_path / "silver_settlements")

    row = [
        _make_valid_row(settlement_id="set_001", transaction_id="trx_001"),
        _make_valid_row(settlement_id="set_002", transaction_id="trx_002"),
    ]
    df = _build_valid_settlement_df(spark_session, row)

    upsert_settlements_to_silver_delta(spark_session, df, target_path)

    loaded_df = spark_session.read.format("delta").load(target_path)
    loaded_row = loaded_df.collect()
    assert DeltaTable.isDeltaTable(spark_session, target_path)
    assert loaded_df.columns == EXPECTED_SETTLEMENT_COLUMNS
    assert len(loaded_row) == 2
    assert {row["transaction_id"] for row in loaded_row} == {"trx_001", "trx_002"}


def test_upsert_settlements_to_silver_delta_updates_newer_and_ignores_stale(
    spark_session: SparkSession, tmp_path: Path
):
    target_path = str(tmp_path / "silver_settlements")

    df = _build_valid_settlement_df(
        spark_session,
        [_make_valid_row(transaction_id="trx_001", settlement_date=date(2026, 12, 5))],
    )
    upsert_settlements_to_silver_delta(spark_session, df, target_path)

    df = _build_valid_settlement_df(
        spark_session,
        [_make_valid_row(transaction_id="trx_001", settlement_date=date(2026, 12, 7))],
    )
    upsert_settlements_to_silver_delta(spark_session, df, target_path)

    df = _build_valid_settlement_df(
        spark_session,
        [
            _make_valid_row(
                transaction_id="trx_001", settlement_date=date(2026, 12, 3)
            ),
            _make_valid_row(
                transaction_id="trx_002", settlement_date=date(2026, 12, 3)
            ),
        ],
    )
    upsert_settlements_to_silver_delta(spark_session, df, target_path)

    loaded_df = spark_session.read.format("delta").load(target_path)
    loaded_row = loaded_df.collect()

    assert len(loaded_row) == 2
    assert {(row["transaction_id"], row["settlement_date"]) for row in loaded_row} == {
        ("trx_001", date(2026, 12, 7)),
        ("trx_002", date(2026, 12, 3)),
    }


def test_upsert_settlements_to_silver_delta_is_idempotent(
    spark_session: SparkSession, tmp_path: Path
):
    target_path = str(tmp_path / "silver_settlemens")
    row = [_make_valid_row()]
    df = _build_valid_settlement_df(spark_session, row)

    upsert_settlements_to_silver_delta(spark_session, df, target_path)
    upsert_settlements_to_silver_delta(spark_session, df, target_path)
    loaded_df = spark_session.read.format("delta").load(target_path)
    loaded_row = loaded_df.collect()

    assert len(loaded_row) == 1


def test_upsert_settlements_to_silver_delta_ignores_empty_dataframe(
    spark_session: SparkSession, tmp_path: Path
):
    target_path = str(tmp_path / "silver_settlemens")
    df = _build_valid_settlement_df(spark_session, [])
    upsert_settlements_to_silver_delta(spark_session, df, target_path)

    assert not DeltaTable.isDeltaTable(spark_session, target_path)


def test_run_settlements_bronze_to_silver_separates_valid_and_quarantine(
    spark_session: SparkSession, tmp_path: Path
):
    bronze_dir = Path(tmp_path / "bronze")
    os.mkdir(bronze_dir)
    silver_dir = str(tmp_path / "silver")
    quarantine_dir = str(tmp_path / "quarantine")
    checkpoint_dir = str(tmp_path / "checkpoint")

    rows = [
        _make_raw_settlement_row(transaction_id="trx_001"),
        _make_raw_settlement_row(transaction_id="trx_001"),
        _make_raw_settlement_row(transaction_id="trx_002", gross_amount="260000.68"),
    ]

    with open(bronze_dir / "settlements.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, EXPECTED_SETTLEMENT_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    run_settlements_bronze_to_silver(
        spark_session, str(bronze_dir), silver_dir, quarantine_dir, checkpoint_dir
    )

    silver_df = spark_session.read.format("delta").load(silver_dir)
    quarantine_df = spark_session.read.format("delta").load(quarantine_dir)
    s_row = silver_df.collect()
    q_row = quarantine_df.collect()

    assert len(s_row) == 1  # check how many row
    assert len(silver_df.columns) == 10
    assert s_row[0]["transaction_id"] == "trx_001"

    assert len(quarantine_df.columns) == 13
    assert "rejection_reason" in quarantine_df.columns
    assert q_row[0]["transaction_id"] == "trx_002"
    assert q_row[0]["rejection_reason"] == "NET_AMOUNT_MISMATCH"


def test_run_settlements_bronze_to_silver_incremental_checkpointing_across_batches(
    spark_session: SparkSession, tmp_path: Path
):
    bronze_dir = Path(tmp_path / "bronze")
    os.mkdir(bronze_dir)
    silver_dir = str(tmp_path / "silver")
    quarantine_dir = str(tmp_path / "quarantine")
    checkpoint_dir = str(tmp_path / "checkpoint")

    batch_1 = [
        _make_raw_settlement_row(
            transaction_id="trx_001", settlement_date=date(2026, 12, 3)
        )
    ]
    with open(
        bronze_dir / "settlements_day1.csv", "w", newline="", encoding="utf-8"
    ) as f:
        writer = csv.DictWriter(f, EXPECTED_SETTLEMENT_COLUMNS)
        writer.writeheader()
        writer.writerows(batch_1)

    run_settlements_bronze_to_silver(
        spark_session, str(bronze_dir), silver_dir, quarantine_dir, checkpoint_dir
    )

    batch_2 = [
        _make_raw_settlement_row(
            transaction_id="trx_002", settlement_date=date(2026, 12, 7)
        )
    ]

    with open(
        bronze_dir / "settlements_day2.csv", "w", newline="", encoding="utf-8"
    ) as f:
        writer = csv.DictWriter(f, EXPECTED_SETTLEMENT_COLUMNS)
        writer.writeheader()
        writer.writerows(batch_2)

    run_settlements_bronze_to_silver(
        spark_session, str(bronze_dir), silver_dir, quarantine_dir, checkpoint_dir
    )
    silver_df = spark_session.read.format("delta").load(silver_dir)
    s_row = silver_df.collect()

    assert len(s_row) == 2
    assert {(row["transaction_id"], row["settlement_date"]) for row in s_row} == {
        ("trx_001", date(2026, 12, 3)),
        ("trx_002", date(2026, 12, 7)),
    }


def test_run_settlements_bronze_to_silver_routes_corrupt_csv_to_quarantine(
    spark_session: SparkSession, tmp_path: Path
):
    bronze_dir = Path(tmp_path / "bronze")
    os.mkdir(bronze_dir)
    silver_dir = str(tmp_path / "silver")
    quarantine_dir = str(tmp_path / "quarantine")
    checkpoint_dir = str(tmp_path / "checkpoint")

    # corrupt row
    header = ",".join(EXPECTED_SETTLEMENT_COLUMNS)
    corrupt_line = "set_999,trx_999,2026-12-08"
    (bronze_dir / "corrupt.csv").write_text(
        f"{header}\n{corrupt_line}\n", encoding="utf-8"
    )

    # valid row
    row = [_make_raw_settlement_row()]

    with open(
        bronze_dir / "settlements_day2.csv", "w", newline="", encoding="utf-8"
    ) as f:
        writer = csv.DictWriter(f, EXPECTED_SETTLEMENT_COLUMNS)
        writer.writeheader()
        writer.writerows(row)

    run_settlements_bronze_to_silver(
        spark_session, str(bronze_dir), silver_dir, quarantine_dir, checkpoint_dir
    )
    silver_df = spark_session.read.format("delta").load(silver_dir)
    quarantine_df = spark_session.read.format("delta").load(quarantine_dir)

    s_row = silver_df.collect()
    q_row = quarantine_df.collect()

    assert len(s_row) == 1
    assert len(q_row) == 1
    assert s_row[0]["transaction_id"] == "trx_001"
    assert q_row[0]["_corrupt_record"] == "set_999,trx_999,2026-12-08"
    assert "MALFORMED_CSV" in q_row[0]["rejection_reason"]
