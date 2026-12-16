"""SparkSession factory supporting local Delta Lake + MinIO S3A and Databricks runtimes."""

import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from payment_recon.config import MINIO_ACCESS_KEY, MINIO_ENDPOINT, MINIO_SECRET_KEY


def _get_env_or_default(name: str, default: str) -> str:
    """
    Read a stripped environment variable or fall back to ``default`` when blank.

    Parameters
    ----------
    name : str
        Environment variable name to look up.
    default : str
        Fallback value returned when ``name`` is unset or whitespace-only.

    Returns
    -------
    str
        Non-empty configuration string.
    """
    return os.getenv(name, "").strip() or default


def _resolve_prebaked_jars(jars_dir: str) -> list[str]:
    """
    Collect sorted JAR file paths from a pre-baked local directory.

    Parameters
    ----------
    jars_dir : str
        Directory path containing pre-baked ``*.jar`` dependencies.

    Returns
    -------
    list[str]
        Sorted list of ``*.jar`` file paths, or an empty list if unavailable.
    """
    if not jars_dir:
        return []
    path = Path(jars_dir)
    if not path.is_dir():
        return []
    return sorted(str(jar) for jar in path.glob("*.jar"))


def get_spark_session(env_mode: str) -> SparkSession:
    """
    Initialize or retrieve a SparkSession configured for the target environment.

    In 'local' mode, configures Delta Lake extensions, DeltaCatalog, Hadoop S3A
    connectors targeting MinIO, and AWS SDK dependencies. When
    ``SPARK_PREBAKED_JARS_DIR`` contains JARs, loads them directly via
    ``spark.jars`` to skip Ivy dependency resolution. In 'databricks' mode,
    retrieves the active cluster session.

    Parameters
    ----------
    env_mode : str
        Target runtime mode ('local' or 'databricks').

    Returns
    -------
    SparkSession
        Configured Spark session instance.

    Raises
    ------
    ValueError
        If `env_mode` is not 'local' or 'databricks'.
    """
    builder = SparkSession.builder.appName("PaymentReconciliationEngine")

    if env_mode == "databricks":
        return builder.getOrCreate()

    elif env_mode == "local":
        local_master = _get_env_or_default("SPARK_LOCAL_MASTER", "local[2]")
        driver_memory = _get_env_or_default("SPARK_DRIVER_MEMORY", "768m")
        shuffle_partitions = _get_env_or_default("SPARK_SHUFFLE_PARTITIONS", "4")
        prebaked_jars_dir = os.getenv("SPARK_PREBAKED_JARS_DIR", "").strip()

        builder = (
            builder.master(local_master)
            .config("spark.driver.memory", driver_memory)
            .config("spark.sql.shuffle.partitions", shuffle_partitions)
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config(
                "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
            .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
            # MinIO requires path-style access.
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
            )
            .config("spark.hadoop.fs.s3a.connection.maximum", "50")
        )

        if prebaked_jars := _resolve_prebaked_jars(prebaked_jars_dir):
            builder = builder.config("spark.jars", ",".join(prebaked_jars))
        else:
            builder = configure_spark_with_delta_pip(
                builder,
                extra_packages=[
                    "org.apache.hadoop:hadoop-aws:3.5.0",
                    "software.amazon.awssdk:bundle:2.57.4",
                ],
            )
        return builder.getOrCreate()
    else:
        raise ValueError(
            'mode not supported, mode supported is "local" and "databricks"'
        )
