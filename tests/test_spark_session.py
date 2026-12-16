from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession

from payment_recon.config import MINIO_ENDPOINT
from payment_recon.spark_session import get_spark_session


def test_get_spark_session_local(spark_session: SparkSession):
    """Verify local mode returns a configured SparkSession instance."""
    assert isinstance(spark_session, SparkSession)


def test_get_spark_session_local_minio_and_delta_config(spark_session: SparkSession):
    """Verify local mode configures Hadoop S3A endpoint and Delta extensions."""
    assert spark_session.conf.get("spark.hadoop.fs.s3a.endpoint") == MINIO_ENDPOINT
    assert (
        spark_session.conf.get("spark.sql.extensions")
        == "io.delta.sql.DeltaSparkSessionExtension"
    )


def test_get_spark_session_databricks_uses_existing_cluster_session():
    """Verify databricks mode calls getOrCreate without local MinIO config."""
    mock_builder = MagicMock(spec=SparkSession.Builder)
    mock_session = MagicMock(spec=SparkSession)
    mock_builder.appName.return_value = mock_builder
    mock_builder.getOrCreate.return_value = mock_session

    with patch("payment_recon.spark_session.SparkSession") as mock_spark_cls:
        mock_spark_cls.builder = mock_builder
        session = get_spark_session(env_mode="databricks")

    assert session is mock_session
    mock_builder.appName.assert_called_once_with("PaymentReconciliationEngine")
    mock_builder.getOrCreate.assert_called_once()
    mock_builder.config.assert_not_called()


def test_get_spark_session_mismatch_mode():
    """Verify ValueError is raised when an unsupported environment mode is provided."""
    with pytest.raises(ValueError):
        get_spark_session(env_mode="aws")


def _build_mock_spark_builder() -> tuple[MagicMock, MagicMock]:
    """Create a chained SparkSession.Builder mock and terminal SparkSession mock."""
    mock_builder = MagicMock(spec=SparkSession.Builder)
    mock_session = MagicMock(spec=SparkSession)
    mock_builder.appName.return_value = mock_builder
    mock_builder.master.return_value = mock_builder
    mock_builder.config.return_value = mock_builder
    mock_builder.getOrCreate.return_value = mock_session
    return mock_builder, mock_session


def test_get_spark_session_local_uses_prebaked_jars_without_ivy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Verify local mode loads pre-baked JARs via spark.jars and skips Ivy resolution."""
    jar_a = tmp_path / "a-delta.jar"
    jar_b = tmp_path / "b-hadoop.jar"
    jar_a.write_text("", encoding="utf-8")
    jar_b.write_text("", encoding="utf-8")
    (tmp_path / "ignore.txt").write_text("", encoding="utf-8")

    monkeypatch.setenv("SPARK_PREBAKED_JARS_DIR", str(tmp_path))
    mock_builder, mock_session = _build_mock_spark_builder()

    with (
        patch("payment_recon.spark_session.SparkSession") as mock_spark_cls,
        patch(
            "payment_recon.spark_session.configure_spark_with_delta_pip"
        ) as mock_delta_pip,
    ):
        mock_spark_cls.builder = mock_builder
        session = get_spark_session(env_mode="local")

    assert session is mock_session
    mock_delta_pip.assert_not_called()
    config_calls = {
        call.args[0]: call.args[1] for call in mock_builder.config.call_args_list
    }
    assert config_calls["spark.jars"] == f"{jar_a},{jar_b}"


def test_get_spark_session_local_falls_back_to_delta_pip_when_prebaked_empty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Verify local mode falls back to configure_spark_with_delta_pip when JAR dir is empty."""
    monkeypatch.setenv("SPARK_PREBAKED_JARS_DIR", str(tmp_path))
    mock_builder, mock_session = _build_mock_spark_builder()

    with (
        patch("payment_recon.spark_session.SparkSession") as mock_spark_cls,
        patch(
            "payment_recon.spark_session.configure_spark_with_delta_pip",
            return_value=mock_builder,
        ) as mock_delta_pip,
    ):
        mock_spark_cls.builder = mock_builder
        session = get_spark_session(env_mode="local")

    assert session is mock_session
    mock_delta_pip.assert_called_once()


def test_get_spark_session_local_tuning_config(monkeypatch: pytest.MonkeyPatch):
    """Verify local mode applies memory, shuffle, UI, bind, and S3A connection tuning."""
    monkeypatch.setenv("SPARK_PREBAKED_JARS_DIR", "")
    monkeypatch.setenv("SPARK_LOCAL_MASTER", "local[2]")
    monkeypatch.setenv("SPARK_DRIVER_MEMORY", "768m")
    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "4")
    mock_builder, _ = _build_mock_spark_builder()

    with (
        patch("payment_recon.spark_session.SparkSession") as mock_spark_cls,
        patch(
            "payment_recon.spark_session.configure_spark_with_delta_pip",
            return_value=mock_builder,
        ),
    ):
        mock_spark_cls.builder = mock_builder
        get_spark_session(env_mode="local")

    mock_builder.master.assert_called_once_with("local[2]")
    config_calls = {
        call.args[0]: call.args[1] for call in mock_builder.config.call_args_list
    }
    assert config_calls["spark.driver.memory"] == "768m"
    assert config_calls["spark.sql.shuffle.partitions"] == "4"
    assert config_calls["spark.ui.enabled"] == "false"
    assert config_calls["spark.driver.host"] == "127.0.0.1"
    assert config_calls["spark.driver.bindAddress"] == "127.0.0.1"
    assert (
        config_calls["spark.hadoop.fs.s3a.impl"]
        == "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    assert config_calls["spark.hadoop.fs.s3a.connection.maximum"] == "50"


def test_get_spark_session_local_defaults_when_env_unset_or_blank(
    monkeypatch: pytest.MonkeyPatch,
):
    """Verify local mode falls back to safe defaults when Spark tuning env vars are blank or unset."""
    monkeypatch.setenv("SPARK_PREBAKED_JARS_DIR", "")
    monkeypatch.setenv("SPARK_LOCAL_MASTER", "   ")
    monkeypatch.setenv("SPARK_DRIVER_MEMORY", "")
    monkeypatch.delenv("SPARK_SHUFFLE_PARTITIONS", raising=False)
    mock_builder, _ = _build_mock_spark_builder()

    with (
        patch("payment_recon.spark_session.SparkSession") as mock_spark_cls,
        patch(
            "payment_recon.spark_session.configure_spark_with_delta_pip",
            return_value=mock_builder,
        ),
    ):
        mock_spark_cls.builder = mock_builder
        get_spark_session(env_mode="local")

    mock_builder.master.assert_called_once_with("local[2]")
    config_calls = {
        call.args[0]: call.args[1] for call in mock_builder.config.call_args_list
    }
    assert config_calls["spark.driver.memory"] == "768m"
    assert config_calls["spark.sql.shuffle.partitions"] == "4"
