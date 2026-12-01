import itertools
from pathlib import Path
from unittest.mock import ANY, MagicMock, patch

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DeadlineExceeded, TooManyRequests
from mypy_boto3_s3 import S3Client

from ingestion.storage_uploader import (
    _upload_s3_object,
    _upload_volume_file,
    ensure_bucket_exists,
    get_databricks_client,
    get_s3_client,
    rate_limit,
    upload_file_to_bucket,
    upload_file_to_volume,
)
from payment_recon.config import MINIO_ACCESS_KEY, MINIO_ENDPOINT, MINIO_SECRET_KEY


@pytest.fixture(autouse=True)
def _reset_upload_rate_limiters():
    """Reset module-level upload rate limiters around every test for isolation."""
    _upload_s3_object.reset_rate_limit()
    _upload_volume_file.reset_rate_limit()
    yield
    _upload_s3_object.reset_rate_limit()
    _upload_volume_file.reset_rate_limit()


def test_get_s3_client():
    with patch("ingestion.storage_uploader.boto3.client") as mock_get_s3_client:
        get_s3_client()

        mock_get_s3_client.assert_called_once_with(
            "s3",
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
            endpoint_url=MINIO_ENDPOINT,
        )


def test_ensure_bucket_exists_when_not_found():
    mock_s3_client = MagicMock(spec=S3Client)
    mock_s3_client.head_bucket.side_effect = ClientError(
        {"Error": {"Code": "404", "Message": "Not Found"}},
        "HeadBucket",
    )

    ensure_bucket_exists(bucket_name="test-bucket", s3_client=mock_s3_client)

    mock_s3_client.head_bucket.assert_called_once_with(Bucket="test-bucket")
    mock_s3_client.create_bucket.assert_called_once_with(Bucket="test-bucket")


def test_ensure_bucket_exists_when_already_exist():
    mock_s3_client = MagicMock(spec=S3Client)

    ensure_bucket_exists(bucket_name="test-bucket", s3_client=mock_s3_client)

    mock_s3_client.head_bucket.assert_called_once_with(Bucket="test-bucket")
    mock_s3_client.create_bucket.assert_not_called()


def test_ensure_bucket_exists_raises_on_other_client_error():
    mock_s3_client = MagicMock(spec=S3Client)
    mock_s3_client.head_bucket.side_effect = ClientError(
        {"Error": {"Code": "403", "Message": "Forbidden"}},
        "HeadBucket",
    )

    with pytest.raises(ClientError):
        ensure_bucket_exists(bucket_name="test-bucket", s3_client=mock_s3_client)

    mock_s3_client.head_bucket.assert_called_once_with(Bucket="test-bucket")
    mock_s3_client.create_bucket.assert_not_called()


def test_upload_file_success_with_custom_key(tmp_path: Path):
    file = tmp_path / "settlement.csv"
    file.write_text("sample_text")
    mock_s3_client = MagicMock(spec=S3Client)

    url = upload_file_to_bucket(
        file_path=file,
        bucket_name="payment-recon",
        object_key="bronze/settlements/settlement.csv",
        s3_client=mock_s3_client,
    )

    mock_s3_client.head_bucket.assert_called_once_with(Bucket="payment-recon")
    mock_s3_client.upload_file.assert_called_once_with(
        str(file),
        "payment-recon",
        "bronze/settlements/settlement.csv",
    )
    assert url == "s3a://payment-recon/bronze/settlements/settlement.csv"


def test_upload_file_strips_leading_slash_from_object_key(tmp_path: Path):
    file = tmp_path / "settlement.csv"
    file.write_text("sample_text")
    mock_s3_client = MagicMock(spec=S3Client)

    url = upload_file_to_bucket(
        file_path=file,
        bucket_name="payment-recon",
        object_key="/bronze/settlements/settlement.csv",
        s3_client=mock_s3_client,
    )

    mock_s3_client.upload_file.assert_called_once_with(
        str(file),
        "payment-recon",
        "bronze/settlements/settlement.csv",
    )
    assert url == "s3a://payment-recon/bronze/settlements/settlement.csv"


def test_upload_file_default_key_fallback(tmp_path: Path):
    file = tmp_path / "webhook_data.json"
    file.write_text("sample_text")
    mock_s3_client = MagicMock(spec=S3Client)

    url = upload_file_to_bucket(
        file_path=file,
        bucket_name="payment-recon",
        s3_client=mock_s3_client,
    )

    mock_s3_client.upload_file.assert_called_once_with(
        str(file),
        "payment-recon",
        "webhook_data.json",
    )
    assert url == "s3a://payment-recon/webhook_data.json"


def test_upload_file_missing_local_file_raises_error(tmp_path: Path):
    file = tmp_path / "webhook_data.json"
    mock_s3_client = MagicMock(spec=S3Client)

    with pytest.raises(FileNotFoundError):
        upload_file_to_bucket(
            file_path=file,
            bucket_name="payment-recon",
            object_key="data_sample/bronze/settlement.csv",
            s3_client=mock_s3_client,
        )

    mock_s3_client.head_bucket.assert_not_called()
    mock_s3_client.upload_file.assert_not_called()


def test_upload_file_initializes_client_if_none(tmp_path: Path):
    file = tmp_path / "webhook_data.json"
    file.write_text("sample_text")

    with patch("ingestion.storage_uploader.get_s3_client") as mock_get_s3_client:
        mock_client_instance = MagicMock(spec=S3Client)
        mock_get_s3_client.return_value = mock_client_instance

        upload_file_to_bucket(file_path=file, bucket_name="payment-recon")

        mock_get_s3_client.assert_called_once()


def test_get_databricks_client_missing_credentials_raises_error(monkeypatch):
    monkeypatch.delenv("DATABRICKS_HOST", False)
    monkeypatch.delenv("DATABRICKS_TOKEN", False)
    with pytest.raises(ValueError):
        get_databricks_client(host="", token=None)


def test_upload_file_to_volume_missing_file_raises_error(tmp_path: Path):
    path = tmp_path / "webhook.json"
    mock_dbx = MagicMock(spec=WorkspaceClient)

    with pytest.raises(FileNotFoundError):
        upload_file_to_volume(
            file_path=path,
            object_key="data_sample/bronze/webhook.json",
            dbx_client=mock_dbx,
        )

    mock_dbx.files.upload.assert_not_called()


def test_upload_file_to_volume_success_and_path_normalization(tmp_path: Path):
    path = tmp_path / "webhook.json"
    path.write_text('{"event": "test"}')
    mock_dbx = MagicMock(spec=WorkspaceClient)

    expected_target_path = (
        "/Volumes/workspace/payment_recon/bronze/webhooks/year=2026/webhook.json"
    )

    url = upload_file_to_volume(
        file_path=path,
        object_key="/bronze/webhooks/year=2026/webhook.json",
        dbx_client=mock_dbx,
    )

    mock_dbx.files.upload.assert_called_once_with(
        file_path=expected_target_path, contents=ANY, overwrite=True
    )
    assert url == expected_target_path


def test_upload_file_to_volume_default_key_fallback(tmp_path: Path):
    path = tmp_path / "webhook.json"
    path.write_text('{"event": "test"}')
    mock_dbx = MagicMock(spec=WorkspaceClient)

    url = upload_file_to_volume(
        file_path=path,
        dbx_client=mock_dbx,
    )

    mock_dbx.files.upload.assert_called_once_with(
        file_path="/Volumes/workspace/payment_recon/bronze/webhook.json",
        contents=ANY,
        overwrite=True,
    )
    assert url == "/Volumes/workspace/payment_recon/bronze/webhook.json"


def test_upload_file_to_volume_propagates_sdk_error(tmp_path: Path):
    path = tmp_path / "webhook.json"
    path.write_text('{"event": "test"}')
    mock_dbx = MagicMock(spec=WorkspaceClient)
    mock_dbx.files.upload.side_effect = RuntimeError("Databricks API 403 Forbidden")

    with pytest.raises(RuntimeError, match="Databricks API 403 Forbidden"):
        upload_file_to_volume(
            file_path=path,
            object_key="/bronze/webhooks/year=2026/webhook.json",
            dbx_client=mock_dbx,
        )


def test_upload_file_to_volume_initializes_client_if_none(tmp_path: Path):
    """Verify upload_file_to_volume instantiates Databricks client when dbx_client=None."""
    path = tmp_path / "wh.json"
    path.write_text("{}")
    mock_dbx = MagicMock(spec=WorkspaceClient)

    with patch(
        "ingestion.storage_uploader.get_databricks_client", return_value=mock_dbx
    ) as mock_get_dbx:
        url = upload_file_to_volume(file_path=path, dbx_client=None)
        mock_get_dbx.assert_called_once()
        mock_dbx.files.upload.assert_called_once()
        assert url.startswith("/Volumes/")


def test_get_databricks_client_strips_trailing_slash():
    """Verify get_databricks_client strips trailing slashes from host URL."""
    with patch("ingestion.storage_uploader.WorkspaceClient") as mock_ws_cls:
        get_databricks_client(
            host="https://adb-123.cloud.databricks.com///", token="dapi_token"
        )

    mock_ws_cls.assert_called_once_with(
        host="https://adb-123.cloud.databricks.com", token="dapi_token"
    )


def test_upload_file_to_bucket_retries_on_transient_client_error_then_succeeds(
    tmp_path: Path,
):
    """Verify S3 upload retries transient 429/503 errors without repeating head_bucket."""
    file_path = tmp_path / "webhook.json"
    file_path.write_text("{}")
    mock_s3 = MagicMock(spec=S3Client)
    mock_s3.upload_file.side_effect = [
        ClientError({"Error": {"Code": "429", "Message": "Too Many"}}, "PutObject"),
        ClientError({"Error": {"Code": "503", "Message": "Unavailable"}}, "PutObject"),
        None,
    ]

    with (
        patch("ingestion.storage_uploader.random.uniform", return_value=0.1),
        patch(
            "ingestion.storage_uploader.time.monotonic",
            side_effect=itertools.count(1.0, 1.0),
        ),
        patch("ingestion.storage_uploader.time.sleep") as mock_sleep,
    ):
        uri = upload_file_to_bucket(
            file_path=file_path,
            bucket_name="payment-recon",
            object_key="bronze/webhooks/webhook.json",
            s3_client=mock_s3,
        )

    assert uri == "s3a://payment-recon/bronze/webhooks/webhook.json"
    mock_s3.head_bucket.assert_called_once_with(Bucket="payment-recon")
    assert mock_s3.upload_file.call_count == 3
    assert [c.args[0] for c in mock_sleep.call_args_list] == [0.6, 1.1]


def test_upload_file_to_bucket_retries_on_botocore_endpoint_connection_error(
    tmp_path: Path,
):
    """Verify Boto3 EndpointConnectionError is treated as transient and retried."""
    file_path = tmp_path / "webhook.json"
    file_path.write_text("{}")
    mock_s3 = MagicMock(spec=S3Client)
    mock_s3.upload_file.side_effect = [
        EndpointConnectionError(endpoint_url="http://localhost:9000"),
        None,
    ]

    with (
        patch("ingestion.storage_uploader.random.uniform", return_value=0.0),
        patch(
            "ingestion.storage_uploader.time.monotonic",
            side_effect=itertools.count(1.0, 1.0),
        ),
        patch("ingestion.storage_uploader.time.sleep") as mock_sleep,
    ):
        uri = upload_file_to_bucket(
            file_path=file_path, bucket_name="payment-recon", s3_client=mock_s3
        )

    assert uri == "s3a://payment-recon/webhook.json"
    assert mock_s3.upload_file.call_count == 2
    assert [c.args[0] for c in mock_sleep.call_args_list] == [0.5]


def test_ensure_bucket_exists_retries_transient_client_error():
    """Verify ensure_bucket_exists retries transient 503 ClientError."""
    mock_s3 = MagicMock(spec=S3Client)
    mock_s3.head_bucket.side_effect = [
        ClientError({"Error": {"Code": "503", "Message": "Unavailable"}}, "HeadBucket"),
        None,
    ]

    with (
        patch("ingestion.storage_uploader.random.uniform", return_value=0.0),
        patch("ingestion.storage_uploader.time.sleep") as mock_sleep,
    ):
        ensure_bucket_exists(bucket_name="test-bucket", s3_client=mock_s3)

    assert mock_s3.head_bucket.call_count == 2
    assert [c.args[0] for c in mock_sleep.call_args_list] == [0.5]


def test_upload_file_to_bucket_raises_after_max_retries_exhausted(tmp_path: Path):
    """Verify S3 upload re-raises transient error once max_retries is exhausted."""
    file_path = tmp_path / "webhook.json"
    file_path.write_text("{}")
    mock_s3 = MagicMock(spec=S3Client)
    err = ClientError({"Error": {"Code": "503", "Message": "Unavailable"}}, "PutObject")
    mock_s3.upload_file.side_effect = [err, err, err, err]

    with (
        patch("ingestion.storage_uploader.random.uniform", return_value=0.0),
        patch(
            "ingestion.storage_uploader.time.monotonic",
            side_effect=itertools.count(1.0, 1.0),
        ),
        patch("ingestion.storage_uploader.time.sleep") as mock_sleep,
        pytest.raises(ClientError),
    ):
        upload_file_to_bucket(
            file_path=file_path,
            bucket_name="payment-recon",
            s3_client=mock_s3,
        )

    assert mock_s3.upload_file.call_count == 4
    assert [c.args[0] for c in mock_sleep.call_args_list] == [0.5, 1.0, 2.0]


def test_upload_file_to_bucket_does_not_retry_non_transient_client_error(
    tmp_path: Path,
):
    """Verify non-transient 403 ClientError fails immediately without retry sleeps."""
    file_path = tmp_path / "webhook.json"
    file_path.write_text("{}")
    mock_s3 = MagicMock(spec=S3Client)
    mock_s3.upload_file.side_effect = ClientError(
        {"Error": {"Code": "403", "Message": "Forbidden"}}, "PutObject"
    )

    with (
        patch(
            "ingestion.storage_uploader.time.monotonic",
            side_effect=itertools.count(1.0, 1.0),
        ),
        patch("ingestion.storage_uploader.time.sleep") as mock_sleep,
        pytest.raises(ClientError),
    ):
        upload_file_to_bucket(
            file_path=file_path,
            bucket_name="payment-recon",
            s3_client=mock_s3,
        )

    assert mock_s3.upload_file.call_count == 1
    mock_sleep.assert_not_called()


@pytest.mark.parametrize(
    "transient_exc",
    [TooManyRequests("rate limited"), DeadlineExceeded("gateway timeout")],
)
def test_upload_file_to_volume_retries_on_databricks_transient_errors(
    tmp_path: Path, transient_exc: Exception
):
    """Verify Databricks volume upload retries transient errors and reopens file cleanly."""
    file_path = tmp_path / "webhook.json"
    file_path.write_text('{"event": "test"}')
    mock_dbx = MagicMock(spec=WorkspaceClient)
    uploaded_payloads: list[bytes] = []

    def upload_side_effect(*, file_path: str, contents, overwrite: bool):
        uploaded_payloads.append(contents.read())
        if len(uploaded_payloads) == 1:
            raise transient_exc

    mock_dbx.files.upload.side_effect = upload_side_effect

    with (
        patch("ingestion.storage_uploader.random.uniform", return_value=0.0),
        patch(
            "ingestion.storage_uploader.time.monotonic",
            side_effect=itertools.count(1.0, 1.0),
        ),
        patch("ingestion.storage_uploader.time.sleep") as mock_sleep,
    ):
        target = upload_file_to_volume(file_path=file_path, dbx_client=mock_dbx)

    assert target == "/Volumes/workspace/payment_recon/bronze/webhook.json"
    assert mock_dbx.files.upload.call_count == 2
    assert uploaded_payloads == [b'{"event": "test"}', b'{"event": "test"}']
    assert [c.args[0] for c in mock_sleep.call_args_list] == [0.5]


def test_rate_limit_enforces_minimum_interval_between_calls():
    """Verify rate_limit sleeps only for the remaining deficit below min_interval."""
    ticks = iter([1.0, 1.2, 1.5, 2.2, 2.2])
    sleeps: list[float] = []

    @rate_limit(
        min_interval_seconds=0.5,
        clock=lambda: next(ticks),
        sleeper=sleeps.append,
    )
    def ping(value: str) -> str:
        return value

    assert ping("a") == "a"
    assert ping("b") == "b"
    assert ping("c") == "c"

    assert len(sleeps) == 1
    assert sleeps[0] == pytest.approx(0.3)
