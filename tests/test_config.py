import importlib

import pytest

from payment_recon import config
from payment_recon.config import (
    BRONZE_FX_RATES_PATH,
    BRONZE_SETTLEMENTS_PATH,
    BRONZE_WEBHOOKS_PATH,
    CHECKPOINTS_SETTLEMENTS,
    CHECKPOINTS_WEBHOOKS,
    QUARANTINE_SETTLEMENTS,
    QUARANTINE_WEBHOOKS,
    SILVER_PATH,
    STORAGE_PATHS,
    detect_environment,
    resolve_storage_paths,
)


def test_detect_environment_local(monkeypatch):
    monkeypatch.setenv("ENV_MODE", "local")

    assert detect_environment() == "local"


def test_detect_environment_databricks(monkeypatch):
    monkeypatch.setenv("ENV_MODE", "databricks")

    assert detect_environment() == "databricks"


def test_detect_environment_default_to_local(monkeypatch):
    monkeypatch.delenv("ENV_MODE", raising=False)
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)

    assert detect_environment() == "local"


def test_detect_environment_fallback_databricks(monkeypatch):
    monkeypatch.delenv("ENV_MODE", raising=False)
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "14.3")

    assert detect_environment() == "databricks"


@pytest.mark.parametrize(
    "raw_mode,expected",
    [
        ("LoCAl  ", "local"),
        ("  DaTaBrIcKs\t", "databricks"),
        ("", ""),
    ],
)
def test_detect_environment_handles_whitespace_and_casing(
    monkeypatch, raw_mode: str, expected: str
):
    monkeypatch.setenv("ENV_MODE", raw_mode)

    assert detect_environment() == expected


def test_detect_environment_env_source_injection_and_precedence():
    assert detect_environment(env_source={}) == "local"
    assert detect_environment(env_source={"DATABRICKS_RUNTIME_VERSION": ""}) == (
        "databricks"
    )
    assert (
        detect_environment(
            env_source={"ENV_MODE": "local", "DATABRICKS_RUNTIME_VERSION": "14.3"}
        )
        == "local"
    )


def test_resolve_storage_paths_local():
    storage_paths = resolve_storage_paths(mode="local")

    assert storage_paths == {
        "webhooks": "s3a://payment-recon/bronze/webhooks",
        "settlements": "s3a://payment-recon/bronze/settlements",
        "fx_rates": "s3a://payment-recon/bronze/fx_rates",
        "silver": "s3a://payment-recon/silver",
        "quarantine_webhooks": "s3a://payment-recon/silver/quarantine_webhooks",
        "quarantine_settlements": "s3a://payment-recon/silver/quarantine_settlements",
        "checkpoints_webhooks": "s3a://payment-recon/checkpoints/webhooks",
        "checkpoints_settlements": "s3a://payment-recon/checkpoints/settlements",
    }


def test_resolve_storage_paths_databricks():
    storage_paths = resolve_storage_paths(
        mode="databricks",
        volume_base_path="/Volumes/workspace/payment_recon/bronze",
    )

    assert storage_paths == {
        "webhooks": "/Volumes/workspace/payment_recon/bronze/webhooks",
        "settlements": "/Volumes/workspace/payment_recon/bronze/settlements",
        "fx_rates": "/Volumes/workspace/payment_recon/bronze/fx_rates",
        "silver": "/Volumes/workspace/payment_recon/silver",
        "quarantine_webhooks": "/Volumes/workspace/payment_recon/silver/quarantine_webhooks",
        "quarantine_settlements": "/Volumes/workspace/payment_recon/silver/quarantine_settlements",
        "checkpoints_webhooks": "/Volumes/workspace/payment_recon/checkpoints/webhooks",
        "checkpoints_settlements": "/Volumes/workspace/payment_recon/checkpoints/settlements",
    }


def test_resolve_storage_paths_custom_name_bucket():
    storage_paths = resolve_storage_paths(mode="local", bucket_name="custom-bucket")

    assert storage_paths == {
        "webhooks": "s3a://custom-bucket/bronze/webhooks",
        "settlements": "s3a://custom-bucket/bronze/settlements",
        "fx_rates": "s3a://custom-bucket/bronze/fx_rates",
        "silver": "s3a://custom-bucket/silver",
        "quarantine_webhooks": "s3a://custom-bucket/silver/quarantine_webhooks",
        "quarantine_settlements": "s3a://custom-bucket/silver/quarantine_settlements",
        "checkpoints_webhooks": "s3a://custom-bucket/checkpoints/webhooks",
        "checkpoints_settlements": "s3a://custom-bucket/checkpoints/settlements",
    }


@pytest.mark.parametrize(
    "volume_base_path,expected_bronze,expected_root",
    [
        (
            "/Volumes/custom_cat/custom_schema/bronze///",
            "/Volumes/custom_cat/custom_schema/bronze",
            "/Volumes/custom_cat/custom_schema",
        ),
        (
            "/Volumes/custom_cat/custom_schema/",
            "/Volumes/custom_cat/custom_schema",
            "/Volumes/custom_cat/custom_schema",
        ),
    ],
)
def test_resolve_storage_paths_databricks_custom_volume_path(
    volume_base_path: str, expected_bronze: str, expected_root: str
):
    storage_paths = resolve_storage_paths(
        mode="databricks", volume_base_path=volume_base_path
    )

    assert storage_paths == {
        "webhooks": f"{expected_bronze}/webhooks",
        "settlements": f"{expected_bronze}/settlements",
        "fx_rates": f"{expected_bronze}/fx_rates",
        "silver": f"{expected_root}/silver",
        "quarantine_webhooks": f"{expected_root}/silver/quarantine_webhooks",
        "quarantine_settlements": f"{expected_root}/silver/quarantine_settlements",
        "checkpoints_webhooks": f"{expected_root}/checkpoints/webhooks",
        "checkpoints_settlements": f"{expected_root}/checkpoints/settlements",
    }


@pytest.mark.parametrize("mode", ["  LOCAL  ", "\tDaTaBrIcKs "])
def test_resolve_storage_paths_normalizes_mode(mode: str):
    storage_paths = resolve_storage_paths(mode=mode)

    assert set(storage_paths.keys()) == {
        "webhooks",
        "settlements",
        "fx_rates",
        "silver",
        "quarantine_webhooks",
        "quarantine_settlements",
        "checkpoints_webhooks",
        "checkpoints_settlements",
    }


@pytest.mark.parametrize("invalid_mode", ["aws", "", "   ", "prod"])
def test_resolve_storage_paths_invalid_mode_raises_error(invalid_mode: str):
    with pytest.raises(ValueError, match="mode inputted not supported"):
        resolve_storage_paths(mode=invalid_mode)


def test_module_level_path_constants_match_storage_paths():
    assert BRONZE_WEBHOOKS_PATH == STORAGE_PATHS["webhooks"]
    assert BRONZE_SETTLEMENTS_PATH == STORAGE_PATHS["settlements"]
    assert BRONZE_FX_RATES_PATH == STORAGE_PATHS["fx_rates"]
    assert SILVER_PATH == STORAGE_PATHS["silver"]
    assert QUARANTINE_WEBHOOKS == STORAGE_PATHS["quarantine_webhooks"]
    assert QUARANTINE_SETTLEMENTS == STORAGE_PATHS["quarantine_settlements"]
    assert CHECKPOINTS_WEBHOOKS == STORAGE_PATHS["checkpoints_webhooks"]
    assert CHECKPOINTS_SETTLEMENTS == STORAGE_PATHS["checkpoints_settlements"]


def test_config_reload_resolves_databricks_and_local_module_constants(monkeypatch):
    try:
        with monkeypatch.context() as mp:
            mp.setenv("ENV_MODE", "databricks")
            mp.setenv("DATABRICKS_VOLUME_BASE_PATH", "/Volumes/test/recon/bronze")
            reloaded = importlib.reload(config)

            assert reloaded.ENV_MODE == "databricks"
            assert (
                reloaded.BRONZE_WEBHOOKS_PATH == "/Volumes/test/recon/bronze/webhooks"
            )
            assert reloaded.SILVER_PATH == "/Volumes/test/recon/silver"
            assert (
                reloaded.QUARANTINE_WEBHOOKS
                == "/Volumes/test/recon/silver/quarantine_webhooks"
            )
            assert (
                reloaded.QUARANTINE_SETTLEMENTS
                == "/Volumes/test/recon/silver/quarantine_settlements"
            )
            assert (
                reloaded.CHECKPOINTS_WEBHOOKS
                == "/Volumes/test/recon/checkpoints/webhooks"
            )
            assert (
                reloaded.CHECKPOINTS_SETTLEMENTS
                == "/Volumes/test/recon/checkpoints/settlements"
            )

        with monkeypatch.context() as mp:
            mp.setenv("ENV_MODE", "local")
            mp.setenv("STORAGE_BUCKET_NAME", "env-bucket")
            reloaded = importlib.reload(config)

            assert reloaded.ENV_MODE == "local"
            assert reloaded.BRONZE_WEBHOOKS_PATH == "s3a://env-bucket/bronze/webhooks"
            assert (
                reloaded.QUARANTINE_SETTLEMENTS
                == "s3a://env-bucket/silver/quarantine_settlements"
            )
            assert (
                reloaded.CHECKPOINTS_SETTLEMENTS
                == "s3a://env-bucket/checkpoints/settlements"
            )
    finally:
        importlib.reload(config)
