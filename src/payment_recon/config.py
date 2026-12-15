"""Environment detection and dual-mode (MinIO local vs Databricks) storage path configuration."""

import os
from collections.abc import Mapping

from dotenv import load_dotenv

load_dotenv()


def _get_env(key: str, default: str = "") -> str:
    """Return stripped environment variable value, or `default` when unset or blank."""
    return os.getenv(key, "").strip() or default


def detect_environment(env_source: Mapping[str, str] | None = None) -> str:
    """
    Detect whether the runtime environment is 'local' or 'databricks'.

    Checks ENV_MODE first (ignoring blank values), falls back to
    DATABRICKS_RUNTIME_VERSION, and defaults to 'local'.

    Parameters
    ----------
    env_source : Mapping[str, str] | None, default=None
        Environment mapping to evaluate. Defaults to `os.environ`.

    Returns
    -------
    str
        Normalized environment identifier ('local' or 'databricks').
    """
    source = env_source if env_source is not None else os.environ
    raw_mode = source.get("ENV_MODE")

    if raw_mode and raw_mode.strip():
        return raw_mode.strip().lower()

    if "DATABRICKS_RUNTIME_VERSION" in source:
        return "databricks"

    return "local"


DATABRICKS_VOLUME_BASE_PATH: str = _get_env(
    "DATABRICKS_VOLUME_BASE_PATH", "/Volumes/workspace/payment_recon/bronze"
).rstrip("/")


def resolve_storage_paths(
    mode: str,
    bucket_name: str = "payment-recon",
    volume_base_path: str | None = None,
) -> dict[str, str]:
    """
    Resolve storage paths for Bronze, Silver, Quarantine, and Checkpoint layers.

    Parameters
    ----------
    mode : str
        Target runtime mode ('local' or 'databricks').
    bucket_name : str, default="payment-recon"
        Target MinIO bucket name for local S3A URIs.
    volume_base_path : str | None, default=None
        Base Unity Catalog Volume path for Databricks runtime mode. Defaults to
        `DATABRICKS_VOLUME_BASE_PATH` at call time.

    Returns
    -------
    dict[str, str]
        Mapping of layer names (`webhooks`, `settlements`, `fx_rates`,
        `silver_webhooks`, `silver_settlements`, `quarantine_webhooks`,
        `quarantine_settlements`, `checkpoints_webhooks`,
        `checkpoints_settlements`) to resolved URIs.

    Raises
    ------
    ValueError
        If `mode` is not 'local' or 'databricks', or if the resolved
        `bucket_name` / `volume_base_path` is empty.
    """
    normalized_mode = mode.strip().lower()

    if normalized_mode not in ("local", "databricks"):
        raise ValueError("mode inputted not supported, use 'local' or 'databricks'")

    if normalized_mode == "local":
        normalized_bucket = bucket_name.strip().strip("/")
        if not normalized_bucket:
            raise ValueError("bucket_name cannot be empty")
        base_path = f"s3a://{normalized_bucket}"
        storage_paths = {
            "webhooks": f"{base_path}/bronze/webhooks",
            "settlements": f"{base_path}/bronze/settlements",
            "fx_rates": f"{base_path}/bronze/fx_rates",
            "silver_webhooks": f"{base_path}/silver/webhooks",
            "silver_settlements": f"{base_path}/silver/settlements",
            "quarantine_webhooks": f"{base_path}/silver/quarantine_webhooks",
            "quarantine_settlements": f"{base_path}/silver/quarantine_settlements",
            "checkpoints_webhooks": f"{base_path}/checkpoints/webhooks",
            "checkpoints_settlements": f"{base_path}/checkpoints/settlements",
        }

    elif normalized_mode == "databricks":
        raw_volume = (
            DATABRICKS_VOLUME_BASE_PATH
            if volume_base_path is None
            else volume_base_path
        )
        base_path = raw_volume.strip().rstrip("/")
        if not base_path:
            raise ValueError("volume_base_path cannot be empty")
        root_path = base_path.removesuffix("/bronze")
        storage_paths = {
            "webhooks": f"{base_path}/webhooks",
            "settlements": f"{base_path}/settlements",
            "fx_rates": f"{base_path}/fx_rates",
            "silver_webhooks": f"{root_path}/silver/webhooks",
            "silver_settlements": f"{root_path}/silver/settlements",
            "quarantine_webhooks": f"{root_path}/silver/quarantine_webhooks",
            "quarantine_settlements": f"{root_path}/silver/quarantine_settlements",
            "checkpoints_webhooks": f"{root_path}/checkpoints/webhooks",
            "checkpoints_settlements": f"{root_path}/checkpoints/settlements",
        }

    return storage_paths


ENV_MODE: str = detect_environment()
DATABRICKS_HOST: str = _get_env("DATABRICKS_HOST")
DATABRICKS_TOKEN: str = _get_env("DATABRICKS_TOKEN")

MINIO_ENDPOINT: str = _get_env("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY: str = _get_env("MINIO_ROOT_USER")
MINIO_SECRET_KEY: str = _get_env("MINIO_ROOT_PASSWORD")
STORAGE_BUCKET_NAME: str = _get_env("STORAGE_BUCKET_NAME", "payment-recon")

STORAGE_PATHS: dict[str, str] = resolve_storage_paths(
    ENV_MODE, STORAGE_BUCKET_NAME, DATABRICKS_VOLUME_BASE_PATH
)

BRONZE_WEBHOOKS_PATH: str = STORAGE_PATHS.get("webhooks", "")
BRONZE_SETTLEMENTS_PATH: str = STORAGE_PATHS.get("settlements", "")
BRONZE_FX_RATES_PATH: str = STORAGE_PATHS.get("fx_rates", "")

SILVER_WEBHOOKS: str = STORAGE_PATHS.get("silver_webhooks", "")
SILVER_SETTLEMENTS: str = STORAGE_PATHS.get("silver_settlements", "")
QUARANTINE_WEBHOOKS: str = STORAGE_PATHS.get("quarantine_webhooks", "")
QUARANTINE_SETTLEMENTS: str = STORAGE_PATHS.get("quarantine_settlements", "")
CHECKPOINTS_WEBHOOKS: str = STORAGE_PATHS.get("checkpoints_webhooks", "")
CHECKPOINTS_SETTLEMENTS: str = STORAGE_PATHS.get("checkpoints_settlements", "")
