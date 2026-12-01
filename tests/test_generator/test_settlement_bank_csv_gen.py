import csv
from collections.abc import Iterator
from datetime import date, datetime
from pathlib import Path

from data_gen.settlement_bank_csv_gen import (
    fx_rates,
    generate_batch_settlement,
    save_batch_csv,
    single_settlement,
    stream_settlements,
)
from data_gen.webhook_json_gen import generate_batch_webhook, stream_webhooks

EXPECTED_SETTLEMENT_KEYS = {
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
}


def test_settlement_schema_datatypes():
    settlement_data = single_settlement()

    assert set(settlement_data.keys()) == EXPECTED_SETTLEMENT_KEYS

    string_col = ["settlement_id", "transaction_id", "bank_name", "settlement_currency"]
    for col in string_col:
        assert isinstance(settlement_data[col], str)

    float_int_col = [
        "gross_amount",
        "fee_amount",
        "net_settled_amount",
        "applied_fx_rate",
    ]
    for col in float_int_col:
        assert isinstance(settlement_data[col], (float, int))

    assert settlement_data["settlement_currency"] == "IDR"
    assert datetime.strptime(settlement_data["settlement_date"], "%Y-%m-%d")
    assert datetime.strptime(settlement_data["transaction_date"], "%Y-%m-%d")


def test_settlement_matches_webhook_transaction_id():
    webhooks = generate_batch_webhook(count=5, anomaly_rate=0.0)
    target_webhook = webhooks[0]
    expected_trx_id = target_webhook["transaction"]["transaction_id"]

    settlement = single_settlement(webhook_data=target_webhook)
    assert settlement["transaction_id"] == expected_trx_id


def test_settlement_date_injection():
    test_settlement_date = date(2026, 11, 5)
    settlement = single_settlement(settlement_date=test_settlement_date)

    assert settlement["settlement_date"] == "2026-11-05"

    batch = generate_batch_settlement(count=5, settlement_date=test_settlement_date)
    for row in batch:
        assert row["settlement_date"] == "2026-11-05"


def test_settlement_anomaly():
    webhook_data = generate_batch_webhook(count=1, anomaly_rate=0.0)
    target_webhook = webhook_data[0]
    expected_gross = round(
        target_webhook["transaction"]["amount"]
        * fx_rates[target_webhook["transaction"]["currency"]],
        2,
    )

    for _ in range(10):
        settlement = single_settlement(target_webhook, is_anomaly=True)
        is_amount_mismatch = settlement["gross_amount"] != expected_gross
        assert settlement["net_settled_amount"] == round(
            settlement["gross_amount"] - settlement["fee_amount"], 2
        )
        is_ghost_payment = (
            settlement["transaction_id"]
            != target_webhook["transaction"]["transaction_id"]
        )

        settlement_dt = datetime.strptime(settlement["settlement_date"], "%Y-%m-%d")
        transaction_dt = datetime.strptime(settlement["transaction_date"], "%Y-%m-%d")
        is_late_settlement = (settlement_dt - transaction_dt).days > 3

        assert is_amount_mismatch or is_ghost_payment or is_late_settlement

    explicit_date = date(2026, 11, 5)
    anomaly_with_date = single_settlement(
        target_webhook, is_anomaly=True, settlement_date=explicit_date
    )
    assert anomaly_with_date["settlement_date"] == "2026-11-05"


def test_batch_settlement():
    webhook_data = generate_batch_webhook(count=5, anomaly_rate=0.0)
    settlement_data = generate_batch_settlement(
        webhook_data=webhook_data, anomaly_rate=0.0
    )

    assert len(settlement_data) == len(webhook_data)

    for row, wh in zip(settlement_data, webhook_data):
        assert isinstance(row, dict)
        assert row["transaction_id"] == wh["transaction"]["transaction_id"]

        settlement_date = datetime.strptime(row["settlement_date"], "%Y-%m-%d")
        transaction_date = datetime.strptime(row["transaction_date"], "%Y-%m-%d")

        assert (
            row["net_settled_amount"]
            == round(row["gross_amount"] - row["fee_amount"], 2)
            and (settlement_date - transaction_date).days <= 3
        )


def test_save_batch_csv(tmp_path: Path):
    batch_data = generate_batch_settlement(count=5, anomaly_rate=0.0)

    path_target = tmp_path / "test_settlement.csv"
    save_batch_csv(batch_data=batch_data, path=path_target)

    assert path_target.exists()
    with open(path_target, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        assert set(reader.fieldnames or []) == EXPECTED_SETTLEMENT_KEYS
        rows = list(reader)

    assert len(rows) == 5
    assert batch_data[0]["transaction_id"] == rows[0]["transaction_id"]


def test_save_batch_csv_directory_mode(tmp_path: Path):
    batch_data = generate_batch_settlement(count=3, anomaly_rate=0.0)
    target_dir = tmp_path / "bronze_settlements"

    result_path = save_batch_csv(batch_data=batch_data, path=target_dir)

    assert result_path.exists()
    assert result_path.is_file()
    assert result_path.suffix == ".csv"


def test_save_batch_csv_empty_batch(tmp_path: Path):
    """Verify boundary case: saving empty batch or None data does not crash."""
    target_dir = tmp_path / "empty_settlements"
    result_path = save_batch_csv(batch_data=[], path=target_dir)
    assert result_path.parent.exists()

    explicit_csv = tmp_path / "empty.csv"
    result_path_explicit = save_batch_csv(batch_data=None, path=explicit_csv)
    assert result_path_explicit == explicit_csv


def test_save_batch_csv_explicit_filename(tmp_path: Path):
    """Verify saving with explicit filename parameter."""
    target_dir = tmp_path / "explicit_name"
    data = generate_batch_settlement(count=1, anomaly_rate=0.0)
    result_path = save_batch_csv(
        batch_data=data, path=target_dir, file_name="settlement_custom.csv"
    )
    assert result_path.name == "settlement_custom.csv"
    assert result_path.exists()


def test_generate_batch_settlement_negative_or_zero_count():
    """Verify boundary case: zero or negative count generates empty list."""
    assert generate_batch_settlement(webhook_data=None, count=0) == []
    assert generate_batch_settlement(webhook_data=None, count=-5) == []


def test_stream_settlements_lazy_and_composable_with_webhook_stream():
    """Verify stream_settlements consumes a webhook iterator lazily and handles bounds."""
    webhooks = generate_batch_webhook(count=5, anomaly_rate=0.0)
    expected_ids = [wh["transaction"]["transaction_id"] for wh in webhooks]

    settlement_stream = stream_settlements(
        webhook_data=iter(webhooks), anomaly_rate=0.0
    )
    assert isinstance(settlement_stream, Iterator)

    rows = list(settlement_stream)
    assert [row["transaction_id"] for row in rows] == expected_ids

    chained_stream = stream_settlements(
        webhook_data=stream_webhooks(count=3, anomaly_rate=0.0), anomaly_rate=0.0
    )
    assert isinstance(chained_stream, Iterator)
    assert len(list(chained_stream)) == 3
    assert list(stream_settlements(count=0)) == []
    assert list(stream_settlements(count=-3)) == []
