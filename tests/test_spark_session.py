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
