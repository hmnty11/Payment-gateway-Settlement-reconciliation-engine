"""Resilient Bronze object storage uploaders for MinIO S3 and Databricks Unity Catalog Volumes."""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Callable
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, ParamSpec, TypeVar

import boto3
from botocore.exceptions import (
    ClientError,
    ConnectTimeoutError,
    EndpointConnectionError,
    ReadTimeoutError,
)
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import (
    DeadlineExceeded,
    InternalError,
    OperationTimeout,
    RequestLimitExceeded,
    TemporarilyUnavailable,
    TooManyRequests,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

from payment_recon.config import (
    DATABRICKS_HOST,
    DATABRICKS_TOKEN,
    DATABRICKS_VOLUME_BASE_PATH,
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
)

P = ParamSpec("P")
R = TypeVar("R")

_RETRYABLE_S3_ERROR_CODES: frozenset[str] = frozenset(
    {
        "429",
        "500",
        "502",
        "503",
        "504",
        "TooManyRequests",
        "SlowDown",
        "RequestTimeout",
        "InternalError",
        "ServiceUnavailable",
        "Throttling",
        "ThrottlingException",
    }
)
_TRANSIENT_EXCEPTIONS = (
    ConnectionError,
    TimeoutError,
    ConnectTimeoutError,
    EndpointConnectionError,
    ReadTimeoutError,
    DeadlineExceeded,
    InternalError,
    OperationTimeout,
    RequestLimitExceeded,
    TemporarilyUnavailable,
    TooManyRequests,
)


def _is_transient_storage_error(exc: Exception) -> bool:
    """Return True when `exc` represents a transient storage or throttling error."""
    if isinstance(exc, _TRANSIENT_EXCEPTIONS):
        return True
    if isinstance(exc, ClientError):
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        http_status = str(
            exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", "")
        )
        return (
            error_code in _RETRYABLE_S3_ERROR_CODES
            or http_status in _RETRYABLE_S3_ERROR_CODES
        )
    return False


def _validate_local_file(file_path: Path | str) -> Path:
    """Validate that `file_path` exists as a regular file and return it as a Path."""
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")
    return path


def retry_with_backoff(
    max_retries: int = 3,
    base_delay: float = 0.5,
    max_delay: float = 8.0,
    jitter: float = 0.25,
    retry_on: Callable[[Exception], bool] = _is_transient_storage_error,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Retry transient storage failures using exponential backoff with jitter.

    Parameters
    ----------
    max_retries : int, default=3
        Maximum number of retry attempts after the initial call fails.
    base_delay : float, default=0.5
        Initial delay in seconds before the first retry.
    max_delay : float, default=8.0
        Upper bound in seconds on the exponential delay component.
    jitter : float, default=0.25
        Maximum random jitter in seconds added to each retry delay.
    retry_on : Callable[[Exception], bool], default=_is_transient_storage_error
        Predicate returning True when an exception should trigger a retry.

    Returns
    -------
    Callable[[Callable[P, R]], Callable[P, R]]
        Decorator wrapping target functions with retry behavior.
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            for attempt in range(max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except Exception as exc:
                    if attempt >= max_retries or not retry_on(exc):
                        raise
                    delay = min(base_delay * (2**attempt), max_delay) + random.uniform(
                        0, jitter
                    )
                    time.sleep(delay)
            raise AssertionError("Unreachable")  # pragma: no cover

        return wrapper

    return decorator


def rate_limit(
    min_interval_seconds: float = 0.05,
    clock: Callable[[], float] | None = None,
    sleeper: Callable[[float], None] | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Enforce a minimum elapsed interval between consecutive calls to a function.

    Parameters
    ----------
    min_interval_seconds : float, default=0.05
        Minimum delay in seconds between successive invocations. Non-positive
        values disable throttling.
    clock : Callable[[], float] | None, default=None
        Monotonic clock source returning elapsed seconds. Defaults to `time.monotonic`.
    sleeper : Callable[[float], None] | None, default=None
        Sleep callable accepting delay seconds. Defaults to `time.sleep`.

    Returns
    -------
    Callable[[Callable[P, R]], Callable[P, R]]
        Thread-safe rate-limiting decorator exposing `reset_rate_limit()` on the
        wrapped callable.
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        if min_interval_seconds <= 0:
            return func

        lock = threading.Lock()
        last_called: float | None = None

        def reset_rate_limit() -> None:
            nonlocal last_called
            with lock:
                last_called = None

        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            nonlocal last_called
            get_time = clock or time.monotonic
            sleep_fn = sleeper or time.sleep
            with lock:
                if last_called is not None:
                    wait = min_interval_seconds - (get_time() - last_called)
                    if wait > 0:
                        sleep_fn(wait)
                last_called = get_time()
            return func(*args, **kwargs)

        wrapper.reset_rate_limit = reset_rate_limit  # type: ignore[attr-defined]
        return wrapper

    return decorator


def get_s3_client() -> S3Client:
    """
    Initialize a Boto3 S3 client using configured credentials and endpoint.

    Returns
    -------
    S3Client
        Authenticated S3 client instance.
    """
    s3 = boto3.client(
        "s3",
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        endpoint_url=MINIO_ENDPOINT,
    )

    return s3


@retry_with_backoff()
def ensure_bucket_exists(bucket_name: str, s3_client: S3Client | None = None) -> None:
    """
    Verify existence of an S3 bucket and create it if missing.

    Parameters
    ----------
    bucket_name : str
        Target bucket name to verify or create.
    s3_client : S3Client | None, default=None
        Boto3 S3 client. Initialized via `get_s3_client()` if None.

    Raises
    ------
    botocore.exceptions.ClientError
        If an S3 error other than 404 or NoSuchBucket occurs.
    """
    if s3_client is None:
        s3_client = get_s3_client()

    try:
        s3_client.head_bucket(Bucket=bucket_name)

    except ClientError as e:
        error_code = e.response.get("Error", {}).get("Code")

        if error_code == "404" or error_code == "NoSuchBucket":
            s3_client.create_bucket(Bucket=bucket_name)

        else:
            raise


@retry_with_backoff()
@rate_limit()
def _upload_s3_object(
    s3_client: S3Client, file_path: Path, bucket_name: str, object_key: str
) -> None:
    """Upload a validated local file to S3 with rate limiting and retry backoff."""
    s3_client.upload_file(str(file_path), bucket_name, object_key)


def upload_file_to_bucket(
    file_path: Path | str,
    bucket_name: str,
    object_key: str | None = None,
    s3_client: S3Client | None = None,
) -> str:
    """
    Upload a local file to S3/MinIO and return its S3A URI.

    Parameters
    ----------
    file_path : Path | str
        Path to the local source file.
    bucket_name : str
        Destination S3 bucket name.
    object_key : str | None, default=None
        Destination object key. Defaults to the source file name if None.
    s3_client : S3Client | None, default=None
        Boto3 S3 client. Initialized via `get_s3_client()` if None.

    Returns
    -------
    str
        S3A URI in the format `s3a://<bucket_name>/<object_key>`.

    Raises
    ------
    FileNotFoundError
        If `file_path` does not exist or is not a regular file.
    botocore.exceptions.ClientError
        If the upload operation fails.
    """
    file_path = _validate_local_file(file_path)

    if s3_client is None:
        s3_client = get_s3_client()

    ensure_bucket_exists(bucket_name=bucket_name, s3_client=s3_client)

    resolved_key = (object_key or file_path.name).lstrip("/")

    _upload_s3_object(s3_client, file_path, bucket_name, resolved_key)

    return f"s3a://{bucket_name}/{resolved_key}"


def get_databricks_client(
    host: str | None = None, token: str | None = None
) -> WorkspaceClient:
    """
    Initialize a Databricks WorkspaceClient using explicit or configured credentials.

    Parameters
    ----------
    host : str | None, default=None
        Databricks workspace URL. Falls back to `DATABRICKS_HOST` if None.
    token : str | None, default=None
        Databricks personal access token. Falls back to `DATABRICKS_TOKEN` if None.

    Returns
    -------
    WorkspaceClient
        Authenticated Databricks WorkspaceClient instance.

    Raises
    ------
    ValueError
        If either `host` or `token` is empty after fallback resolution.
    """
    if host is None:
        host = DATABRICKS_HOST

    if token is None:
        token = DATABRICKS_TOKEN

    if not host or not token:
        raise ValueError("please input host or token for databricks in .env file")

    else:
        host = host.rstrip("/")

    w = WorkspaceClient(host=host, token=token)
    return w


@retry_with_backoff()
@rate_limit()
def _upload_volume_file(
    dbx_client: WorkspaceClient, file_path: Path, target_volume_path: str
) -> None:
    """Upload a validated local file to a Databricks Volume with rate limiting and retry."""
    with open(file_path, "rb") as f:
        dbx_client.files.upload(
            file_path=target_volume_path, contents=f, overwrite=True
        )


def upload_file_to_volume(
    file_path: Path | str,
    object_key: str | None = None,
    volume_base_path: str = DATABRICKS_VOLUME_BASE_PATH,
    dbx_client: WorkspaceClient | None = None,
) -> str:
    """
    Upload a local file to a Databricks Unity Catalog Volume.

    Strips leading slashes and the 'bronze/' prefix from `object_key` before
    appending it to `volume_base_path`, then uploads with overwrite enabled.

    Parameters
    ----------
    file_path : Path | str
        Path to the local source file.
    object_key : str | None, default=None
        Relative destination path inside the volume. Defaults to the source file name if None.
    volume_base_path : str, default=DATABRICKS_VOLUME_BASE_PATH
        Base Unity Catalog Volume path.
    dbx_client : WorkspaceClient | None, default=None
        Databricks WorkspaceClient. Initialized via `get_databricks_client()` if None.

    Returns
    -------
    str
        Resolved destination path inside the Unity Catalog Volume.

    Raises
    ------
    FileNotFoundError
        If `file_path` does not exist or is not a regular file.
    """
    file_path = _validate_local_file(file_path)

    if dbx_client is None:
        dbx_client = get_databricks_client()

    volume_base_path = volume_base_path.rstrip("/")

    resolved_key = (
        object_key.lstrip("/").removeprefix("bronze/")
        if object_key
        else file_path.name.lstrip("/")
    )

    target_volume_path = f"{volume_base_path}/{resolved_key}"

    _upload_volume_file(dbx_client, file_path, target_volume_path)

    return target_volume_path
