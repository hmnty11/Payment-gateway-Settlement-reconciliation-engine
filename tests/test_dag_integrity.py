"""Unit tests verifying integrity, topology, determinism, and SQL helpers of Airflow DAGs."""

from __future__ import annotations

import ast
import importlib.util
import re
import sys
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest

if TYPE_CHECKING:
    from airflow.dag_processing.dagbag import DagBag
    from airflow.sdk.definitions.dag import DAG

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "airflow" / "dags"
RECON_DAG_FILE = DAGS_DIR / "recon_pipelines.py"
RECON_DAG_ID = "recon_pipelines"

EXPECTED_TASK_DEPENDENCIES: dict[str, set[str]] = {
    "gen_and_ingestion": {"webhooks_silver", "settlements_silver"},
    "webhooks_silver": {"sync_silver_uc_tables"},
    "settlements_silver": {"sync_silver_uc_tables"},
    "sync_silver_uc_tables": {"build_dbt_gold"},
    "build_dbt_gold": set(),
}

FORBIDDEN_CLOCK_METHODS: set[str] = {"now", "utcnow", "today"}
FORBIDDEN_MODULE_CALLS: set[tuple[str, str]] = {("time", "time")}

POSIX_ONLY = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Apache Airflow DagBag requires a POSIX OS (runs in Docker and Linux CI).",
)


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    """Load Airflow DAGs from airflow/dags without requiring a live metadata DB."""
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=DAGS_DIR)


@pytest.fixture(scope="module")
def recon_dag(dagbag: DagBag) -> DAG:
    """Return the parsed recon_pipelines DAG object from DagBag."""
    assert RECON_DAG_ID in dagbag.dags, (
        f"Expected DAG '{RECON_DAG_ID}' not found in DagBag. "
        f"Import errors: {dagbag.import_errors}"
    )
    return dagbag.dags[RECON_DAG_ID]


# ---------------------------------------------------------------------------
# Static AST & Contract Safety Checks (Cross-Platform: Windows, Docker, CI)
# ---------------------------------------------------------------------------


def test_recon_dag_file_has_valid_python_syntax() -> None:
    """Verify recon_pipelines.py exists and parses without Python syntax errors."""
    # Arrange
    assert RECON_DAG_FILE.is_file(), f"Missing DAG file: {RECON_DAG_FILE}"
    source = RECON_DAG_FILE.read_text(encoding="utf-8")

    # Act
    tree = ast.parse(source, filename=str(RECON_DAG_FILE))

    # Assert
    assert isinstance(tree, ast.Module)
    assert len(tree.body) > 0


def test_dags_avoid_nondeterministic_wall_clock_calls() -> None:
    """Verify DAG files rely on Airflow logical_date/ds instead of wall-clock calls."""
    # Arrange
    dag_files = sorted(DAGS_DIR.glob("*.py"))
    assert dag_files, f"No DAG Python files found in {DAGS_DIR}"
    violations: list[str] = []

    # Act
    for dag_file in dag_files:
        tree = ast.parse(dag_file.read_text(encoding="utf-8"), filename=str(dag_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                attr = node.func.attr
                owner = node.func.value
                if attr in FORBIDDEN_CLOCK_METHODS:
                    violations.append(f"{dag_file.name}:{node.lineno} calls .{attr}()")
                elif (
                    isinstance(owner, ast.Name)
                    and (owner.id, attr) in FORBIDDEN_MODULE_CALLS
                ):
                    violations.append(
                        f"{dag_file.name}:{node.lineno} calls {owner.id}.{attr}()"
                    )

    # Assert
    assert not violations, f"Non-deterministic clock calls found: {violations}"


def test_dags_contain_no_hardcoded_databricks_tokens() -> None:
    """Verify DAG files do not embed hardcoded Databricks Personal Access Tokens."""
    # Arrange
    token_pattern = re.compile(r"dapi[0-9a-f]{16,}", re.IGNORECASE)
    dag_files = sorted(DAGS_DIR.glob("*.py"))

    # Act
    matches = [
        dag_file.name
        for dag_file in dag_files
        if token_pattern.search(dag_file.read_text(encoding="utf-8"))
    ]

    # Assert
    assert not matches, f"Potential hardcoded Databricks token found in: {matches}"


# ---------------------------------------------------------------------------
# Airflow DagBag & Helper Integrity Checks (POSIX: Docker Airflow & Linux CI)
# ---------------------------------------------------------------------------


@POSIX_ONLY
def test_dagbag_loads_without_import_errors(dagbag: DagBag) -> None:
    """Verify airflow/dags loads cleanly with zero import errors and registers recon_pipelines."""
    assert dagbag.import_errors == {}, f"DAG import errors: {dagbag.import_errors}"
    assert RECON_DAG_ID in dagbag.dags


@POSIX_ONLY
def test_recon_dag_schedule_and_concurrency_config(recon_dag: DAG) -> None:
    """Verify schedule, start_date, catchup, max_active_runs, and tags match spec."""
    assert recon_dag.schedule == "@daily"
    assert recon_dag.start_date == datetime(2026, 12, 1, tzinfo=UTC)
    assert recon_dag.catchup is False
    assert recon_dag.max_active_runs == 1
    assert {"reconciliation", "pipelines"}.issubset(set(recon_dag.tags))


@POSIX_ONLY
def test_recon_dag_contains_expected_tasks(recon_dag: DAG) -> None:
    """Verify recon_pipelines defines the exact 5 Bronze -> Silver -> UC -> Gold tasks."""
    assert set(recon_dag.task_ids) == set(EXPECTED_TASK_DEPENDENCIES.keys())


@POSIX_ONLY
@pytest.mark.parametrize(
    ("task_id", "expected_downstream"),
    list(EXPECTED_TASK_DEPENDENCIES.items()),
)
def test_recon_dag_task_dependencies(
    recon_dag: DAG, task_id: str, expected_downstream: set[str]
) -> None:
    """Verify parallel Silver fan-out and fan-in topology matches the pipeline contract."""
    # Arrange & Act
    task = recon_dag.get_task(task_id)

    # Assert
    assert set(task.downstream_task_ids) == expected_downstream


@POSIX_ONLY
def test_recon_dag_is_acyclic(recon_dag: DAG) -> None:
    """Verify DAG graph is strictly acyclic and topological order respects every edge."""
    # Act
    ordered_ids = [task.task_id for task in recon_dag.topological_sort()]
    rank = {task_id: idx for idx, task_id in enumerate(ordered_ids)}

    # Assert
    assert len(ordered_ids) == len(recon_dag.tasks)
    for upstream_id, downstream_ids in EXPECTED_TASK_DEPENDENCIES.items():
        for downstream_id in downstream_ids:
            assert rank[upstream_id] < rank[downstream_id], (
                f"Expected '{upstream_id}' before '{downstream_id}' in topological order"
            )


@POSIX_ONLY
def test_recon_dag_default_args_retry_policy(recon_dag: DAG) -> None:
    """Verify DAG default_args enforce exponential backoff retry standards."""
    # Arrange
    default_args = recon_dag.default_args

    # Assert
    assert default_args["retries"] == 3
    assert default_args["retry_delay"] == timedelta(minutes=3)
    assert default_args["retry_exponential_backoff"] is True
    assert default_args["max_retry_delay"] == timedelta(minutes=15)


@POSIX_ONLY
@pytest.mark.parametrize("task_id", sorted(EXPECTED_TASK_DEPENDENCIES.keys()))
def test_recon_dag_tasks_inherit_retry_policy(recon_dag: DAG, task_id: str) -> None:
    """Verify every task in recon_pipelines inherits the exponential backoff retry policy."""
    # Arrange & Act
    task = recon_dag.get_task(task_id)

    # Assert
    assert task.retries >= 1
    assert task.retry_delay > timedelta(0)
    assert task.retry_exponential_backoff is True
    assert task.max_retry_delay is not None
    assert task.max_retry_delay >= task.retry_delay


def _load_recon_dag_module() -> Any:
    """Load ``airflow/dags/recon_pipelines.py`` directly as a module for unit testing."""
    spec = importlib.util.spec_from_file_location("recon_dag_mod", RECON_DAG_FILE)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@POSIX_ONLY
def test_execute_databricks_sql_polls_pending_until_succeeded() -> None:
    """Verify _execute_databricks_sql polls cold PENDING warehouse responses until SUCCEEDED."""
    # Arrange
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import (
        ResultData,
        StatementExecutionAPI,
        StatementResponse,
        StatementState,
        StatementStatus,
    )

    mod = _load_recon_dag_module()

    ws = MagicMock(spec=WorkspaceClient)
    ws.statement_execution = MagicMock(spec=StatementExecutionAPI)
    pending = StatementResponse(
        statement_id="stmt-1",
        status=StatementStatus(state=StatementState.PENDING),
    )
    succeeded = StatementResponse(
        statement_id="stmt-1",
        status=StatementStatus(state=StatementState.SUCCEEDED),
        result=ResultData(data_array=[["42"]]),
    )
    ws.statement_execution.execute_statement.return_value = pending
    ws.statement_execution.get_statement.return_value = succeeded

    # Act
    res = mod._execute_databricks_sql(
        workspace=ws,
        warehouse_id="wh-123",
        statement="SELECT COUNT(*) FROM delta.`/Volumes/test`",
        poll_interval=0.0,
    )
    count = mod._extract_scalar_count(res, "/Volumes/test")

    # Assert
    assert count == 42
    ws.statement_execution.get_statement.assert_called_once_with("stmt-1")


@POSIX_ONLY
@pytest.mark.parametrize("task_id", ["webhooks_silver", "settlements_silver"])
def test_recon_dag_spark_tasks_use_single_slot_pool(
    recon_dag: DAG, task_id: str
) -> None:
    """Verify local Spark tasks share the single-slot spark_local pool."""
    task = recon_dag.get_task(task_id)
    assert task.pool == "spark_local"


@POSIX_ONLY
def test_partition_subpath_formats_hive_partition_date() -> None:
    """Verify _partition_subpath formats YYYY-MM-DD into Hive partition subpath."""
    mod = _load_recon_dag_module()

    assert mod._partition_subpath("2026-04-02") == "year=2026/month=04/day=02"


@POSIX_ONLY
@pytest.mark.parametrize("bad_date", ["2026/04/02", "2026-13-45"])
def test_partition_subpath_rejects_invalid_date(bad_date: str) -> None:
    """Verify _partition_subpath raises ValueError on malformed ISO dates."""
    mod = _load_recon_dag_module()

    with pytest.raises(ValueError):
        mod._partition_subpath(bad_date)


@POSIX_ONLY
def test_silver_tasks_scope_bronze_and_checkpoint_paths(recon_dag: DAG) -> None:
    """Verify Silver tasks scope bronze/checkpoint paths by date while keeping table roots."""
    fake_spark = MagicMock()
    wh_task = recon_dag.get_task("webhooks_silver")
    st_task = recon_dag.get_task("settlements_silver")
    dag_module = sys.modules[wh_task.python_callable.__module__]

    @contextmanager
    def _fake_managed_spark():
        yield fake_spark

    with (
        patch.object(dag_module, "_managed_spark", _fake_managed_spark),
        patch(
            "spark_jobs.bronze_to_silver_webhooks.run_webhooks_bronze_to_silver"
        ) as mock_wh,
        patch(
            "spark_jobs.bronze_to_silver_settlements.run_settlements_bronze_to_silver"
        ) as mock_st,
    ):
        wh_task.python_callable("2026-04-02")
        st_task.python_callable("2026-04-02")

    wh_kwargs = mock_wh.call_args.kwargs
    assert wh_kwargs["bronze_path"].endswith("/year=2026/month=04/day=02")
    assert wh_kwargs["checkpoint_path"].endswith("/year=2026/month=04/day=02")
    assert "year=" not in wh_kwargs["silver_path"]
    assert "year=" not in wh_kwargs["quarantine_path"]

    st_kwargs = mock_st.call_args.kwargs
    assert st_kwargs["bronze_path"].endswith("/year=2026/month=04/day=02")
    assert st_kwargs["checkpoint_path"].endswith("/year=2026/month=04/day=02")
    assert "year=" not in st_kwargs["silver_path"]
    assert "year=" not in st_kwargs["quarantine_path"]
