"""Apache Airflow DAG orchestrating the daily cross-border payment reconciliation pipeline."""

from __future__ import annotations

import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

from airflow.sdk import dag, task

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementResponse
    from pyspark.sql import SparkSession

DBT_PROJECT_DIR: str = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt_recon")
SQL_WAIT_TIMEOUT: str = "50s"
SQL_POLL_INTERVAL_SECONDS: float = 2.0
SQL_MAX_POLL_ATTEMPTS: int = 60
UC_SILVER_WEBHOOKS_TABLE: str = "workspace.payment_recon.silver_webhooks"
UC_SILVER_SETTLEMENTS_TABLE: str = "workspace.payment_recon.silver_settlements"
SPARK_LOCAL_POOL: str = "spark_local"


def _partition_subpath(target_date: str) -> str:
    """
    Convert an ISO execution date string into a Hive-style partition subpath.

    Parameters
    ----------
    target_date : str
        Execution date string in ``YYYY-MM-DD`` format.

    Returns
    -------
    str
        Partition subpath formatted as ``year=YYYY/month=MM/day=DD``.

    Raises
    ------
    ValueError
        If ``target_date`` is not a valid ISO ``YYYY-MM-DD`` calendar date.
    """
    parsed = date.fromisoformat(target_date)
    return f"year={parsed:%Y}/month={parsed:%m}/day={parsed:%d}"


@contextmanager
def _managed_spark() -> Iterator[SparkSession]:
    """
    Create and safely tear down a SparkSession for the active environment mode.

    Yields
    ------
    SparkSession
        Configured SparkSession for either ``local`` (MinIO + Delta Lake) or
        ``databricks`` runtime execution.
    """
    from payment_recon.config import ENV_MODE
    from payment_recon.spark_session import get_spark_session

    spark: SparkSession | None = None
    try:
        spark = get_spark_session(ENV_MODE)
        yield spark
    finally:
        if spark is not None:
            spark.stop()


def _execute_databricks_sql(
    workspace: WorkspaceClient,
    warehouse_id: str,
    statement: str,
    poll_interval: float = SQL_POLL_INTERVAL_SECONDS,
    max_polls: int = SQL_MAX_POLL_ATTEMPTS,
) -> StatementResponse:
    """
    Execute a SQL statement on a Databricks SQL Warehouse with retry and polling.

    Wraps transient Databricks SDK errors via ``retry_with_backoff`` and polls
    ``get_statement`` while a cold Serverless SQL Warehouse remains in
    ``PENDING`` or ``RUNNING`` state beyond the initial wait window.

    Parameters
    ----------
    workspace : WorkspaceClient
        Authenticated Databricks WorkspaceClient instance.
    warehouse_id : str
        Target Databricks SQL Warehouse identifier.
    statement : str
        SQL query or DDL statement to execute.
    poll_interval : float, default=2.0
        Seconds to sleep between statement status polls.
    max_polls : int, default=60
        Maximum status poll iterations before raising a timeout error.

    Returns
    -------
    StatementResponse
        Completed Databricks SQL statement response with ``SUCCEEDED`` state.

    Raises
    ------
    RuntimeError
        If the statement fails, is canceled/closed, omits ``statement_id`` while
        still pending, or exceeds ``max_polls``.
    """
    from databricks.sdk.service.sql import StatementState

    from ingestion.storage_uploader import retry_with_backoff

    @retry_with_backoff()
    def _submit() -> StatementResponse:
        return workspace.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=statement,
            wait_timeout=SQL_WAIT_TIMEOUT,
        )

    @retry_with_backoff()
    def _poll(statement_id: str) -> StatementResponse:
        return workspace.statement_execution.get_statement(statement_id)

    response = _submit()
    polls = 0
    while response.status is not None and response.status.state in (
        StatementState.PENDING,
        StatementState.RUNNING,
    ):
        if not response.statement_id or polls >= max_polls:
            raise RuntimeError(
                f"Databricks SQL statement timed out after {polls} polls: {statement}"
            )
        time.sleep(poll_interval)
        response = _poll(response.statement_id)
        polls += 1

    if response.status is None or response.status.state != StatementState.SUCCEEDED:
        error_msg = (
            response.status.error.message
            if response.status and response.status.error
            else "Unknown SQL error"
        )
        raise RuntimeError(f"Databricks SQL execution failed: {error_msg}")

    return response


def _extract_scalar_count(response: StatementResponse, volumes_path: str) -> int:
    """
    Extract an integer ``COUNT(*)`` scalar from a Databricks ``StatementResponse``.

    Parameters
    ----------
    response : StatementResponse
        Completed SQL statement response for a ``SELECT COUNT(*)`` query.
    volumes_path : str
        Queried Delta Volume path used for clear error context.

    Returns
    -------
    int
        Parsed row count from the first row and column.

    Raises
    ------
    RuntimeError
        If the result payload or data array is missing or empty.
    """
    rows = response.result.data_array if response.result else None
    if not rows or not rows[0] or rows[0][0] is None:
        raise RuntimeError(f"Empty COUNT(*) result returned for volume: {volumes_path}")
    return int(rows[0][0])


def _execute_databricks_sql(
    workspace: WorkspaceClient,
    warehouse_id: str,
    statement: str,
    poll_interval: float = SQL_POLL_INTERVAL_SECONDS,
    max_polls: int = SQL_MAX_POLL_ATTEMPTS,
) -> StatementResponse:
    """
    Execute a SQL statement on a Databricks SQL Warehouse with retry and polling.

    Wraps transient Databricks SDK errors via ``retry_with_backoff`` and polls
    ``get_statement`` while a cold Serverless SQL Warehouse remains in
    ``PENDING`` or ``RUNNING`` state beyond the initial wait window.

    Parameters
    ----------
    workspace : WorkspaceClient
        Authenticated Databricks WorkspaceClient instance.
    warehouse_id : str
        Target Databricks SQL Warehouse identifier.
    statement : str
        SQL query or DDL statement to execute.
    poll_interval : float, default=2.0
        Seconds to sleep between statement status polls.
    max_polls : int, default=60
        Maximum status poll iterations before raising a timeout error.

    Returns
    -------
    StatementResponse
        Completed Databricks SQL statement response with ``SUCCEEDED`` state.

    Raises
    ------
    RuntimeError
        If the statement fails, is canceled/closed, omits ``statement_id`` while
        still pending, or exceeds ``max_polls``.
    """
    from databricks.sdk.service.sql import StatementState

    from ingestion.storage_uploader import retry_with_backoff

    @retry_with_backoff()
    def _submit() -> StatementResponse:
        return workspace.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=statement,
            wait_timeout=SQL_WAIT_TIMEOUT,
        )

    @retry_with_backoff()
    def _poll(statement_id: str) -> StatementResponse:
        return workspace.statement_execution.get_statement(statement_id)

    response = _submit()
    polls = 0
    while (
        response.status is not None
        and response.status.state in (StatementState.PENDING, StatementState.RUNNING)
    ):
        if not response.statement_id or polls >= max_polls:
            raise RuntimeError(
                f"Databricks SQL statement timed out after {polls} polls: {statement}"
            )
        time.sleep(poll_interval)
        response = _poll(response.statement_id)
        polls += 1

    if response.status is None or response.status.state != StatementState.SUCCEEDED:
        error_msg = (
            response.status.error.message
            if response.status and response.status.error
            else "Unknown SQL error"
        )
        raise RuntimeError(f"Databricks SQL execution failed: {error_msg}")

    return response


def _extract_scalar_count(response: StatementResponse, volumes_path: str) -> int:
    """
    Extract an integer ``COUNT(*)`` scalar from a Databricks ``StatementResponse``.

    Parameters
    ----------
    response : StatementResponse
        Completed SQL statement response for a ``SELECT COUNT(*)`` query.
    volumes_path : str
        Queried Delta Volume path used for clear error context.

    Returns
    -------
    int
        Parsed row count from the first row and column.

    Raises
    ------
    RuntimeError
        If the result payload or data array is missing or empty.
    """
    rows = response.result.data_array if response.result else None
    if not rows or not rows[0] or rows[0][0] is None:
        raise RuntimeError(f"Empty COUNT(*) result returned for volume: {volumes_path}")
    return int(rows[0][0])


@dag(
    dag_id="recon_pipelines",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=3),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=15),
    },
    tags=["reconciliation", "pipelines"],
)
def recon_pipelines() -> None:
    """
    Define the daily end-to-end payment reconciliation Airflow DAG.

    Orchestrates Bronze data generation/ingestion, parallel Bronze-to-Silver
    PySpark streaming jobs (webhooks and bank settlements), Unity Catalog
    managed table synchronization (in ``databricks`` mode), and downstream
    ``dbt build`` for Gold marts and data quality tests.
    """

    @task()
    def gen_and_ingestion(**context: Any) -> str:
        """
        Generate daily synthetic Bronze datasets and upload them to object storage.

        Parameters
        ----------
        **context : Any
            Airflow task execution context providing ``ds`` (``YYYY-MM-DD``).

        Returns
        -------
        str
            Logical execution date string (``YYYY-MM-DD``) passed to downstream tasks.
        """
        from spark_jobs.gen_and_ingestion_runner import run_daily_ingestion

        target_date = date.fromisoformat(context["ds"])
        run_daily_ingestion(target_date=target_date)

        return str(context["ds"])

    @task(pool=SPARK_LOCAL_POOL)
    def webhooks_silver(target_date: str) -> str:
        """
        Process Bronze webhook JSON events into the Silver Delta table and DLQ.

        Parameters
        ----------
        target_date : str
            Logical execution date string forwarded from ``gen_and_ingestion``.

        Returns
        -------
        str
            Status message indicating webhooks Silver processing completed.
        """
        from payment_recon.config import (
            BRONZE_WEBHOOKS_PATH,
            CHECKPOINTS_WEBHOOKS,
            QUARANTINE_WEBHOOKS,
            SILVER_WEBHOOKS,
        )
        from spark_jobs.bronze_to_silver_webhooks import run_webhooks_bronze_to_silver

        partition = _partition_subpath(target_date)
        with _managed_spark() as spark:
            run_webhooks_bronze_to_silver(
                spark=spark,
                bronze_path=f"{BRONZE_WEBHOOKS_PATH}/{partition}",
                silver_path=SILVER_WEBHOOKS,
                quarantine_path=QUARANTINE_WEBHOOKS,
                checkpoint_path=f"{CHECKPOINTS_WEBHOOKS}/{partition}",
            )
        return f"uploaded webhooks into silver for {target_date}"

    @task(pool=SPARK_LOCAL_POOL)
    def settlements_silver(target_date: str) -> str:
        """
        Process Bronze bank settlement CSV reports into the Silver Delta table and DLQ.

        Parameters
        ----------
        target_date : str
            Logical execution date string forwarded from ``gen_and_ingestion``.

        Returns
        -------
        str
            Status message indicating settlements Silver processing completed.
        """
        from payment_recon.config import (
            BRONZE_SETTLEMENTS_PATH,
            CHECKPOINTS_SETTLEMENTS,
            QUARANTINE_SETTLEMENTS,
            SILVER_SETTLEMENTS,
        )
        from spark_jobs.bronze_to_silver_settlements import (
            run_settlements_bronze_to_silver,
        )

        partition = _partition_subpath(target_date)
        with _managed_spark() as spark:
            run_settlements_bronze_to_silver(
                spark=spark,
                bronze_path=f"{BRONZE_SETTLEMENTS_PATH}/{partition}",
                silver_path=SILVER_SETTLEMENTS,
                quarantine_path=QUARANTINE_SETTLEMENTS,
                checkpoint_path=f"{CHECKPOINTS_SETTLEMENTS}/{partition}",
            )
        return f"uploaded settlements into silver for {target_date}"

    @task()
    def sync_silver_uc_tables(silver_status: list[str]) -> str:
        """
        Synchronize Silver Volume Delta datasets into Unity Catalog managed tables.

        Skipped automatically when ``ENV_MODE`` is not ``"databricks"``.

        Parameters
        ----------
        silver_status : list[str]
            Completion markers from upstream parallel Silver tasks.

        Returns
        -------
        str
            ``"skipped_local"`` when running locally, or ``"Synced_databricks"``
            after refreshing both Unity Catalog Silver tables.

        Raises
        ------
        ValueError
            If a Silver Delta Volume path contains zero rows.
        RuntimeError
            If Databricks SQL statement execution fails or times out.
        """
        import logging

        from ingestion.storage_uploader import get_databricks_client
        from payment_recon.config import ENV_MODE, SILVER_SETTLEMENTS, SILVER_WEBHOOKS

        log = logging.getLogger(__name__)
        log.info("Upstream Silver completions: %s", silver_status)

        if ENV_MODE != "databricks":
            log.info(
                "Unity Catalog sync skipped because ENV_MODE=%s reads Delta directly.",
                ENV_MODE,
            )
            return "skipped_local"

        workspace = get_databricks_client()
        http_path = os.environ["DATABRICKS_HTTP_PATH"].strip()
        warehouse_id = http_path.rstrip("/").split("/")[-1]

        targets = (
            (UC_SILVER_WEBHOOKS_TABLE, SILVER_WEBHOOKS),
            (UC_SILVER_SETTLEMENTS_TABLE, SILVER_SETTLEMENTS),
        )

        for table_name, volumes_path in targets:
            count_res = _execute_databricks_sql(
                workspace=workspace,
                warehouse_id=warehouse_id,
                statement=f"SELECT COUNT(*) FROM delta.`{volumes_path}`",
            )
            count_row = _extract_scalar_count(count_res, volumes_path)
            if count_row == 0:
                raise ValueError(f"Silver volume is empty: {volumes_path}")

            _execute_databricks_sql(
                workspace=workspace,
                warehouse_id=warehouse_id,
                statement=(
                    f"CREATE OR REPLACE TABLE {table_name} "
                    f"AS SELECT * FROM delta.`{volumes_path}`"
                ),
            )
            log.info(
                "Successfully synchronized %d rows into Databricks %s",
                count_row,
                table_name,
            )

        return "Synced_databricks"

    @task.bash(cwd=DBT_PROJECT_DIR)
    def build_dbt_gold(sync_status: str) -> str:
        """
        Build all dbt seeds, staging/intermediate/marts models, snapshots, and tests.

        Parameters
        ----------
        sync_status : str
            Completion marker from ``sync_silver_uc_tables``.

        Returns
        -------
        str
            Shell command executed inside ``DBT_PROJECT_DIR``.
        """
        _ = sync_status
        return "dbt build"

    target_date = gen_and_ingestion()
    silver = [settlements_silver(target_date), webhooks_silver(target_date)]
    sync_status = sync_silver_uc_tables(silver)
    build_dbt_gold(sync_status)


recon_pipelines()
