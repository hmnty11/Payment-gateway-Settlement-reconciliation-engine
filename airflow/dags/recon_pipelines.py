from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    dag_id="recon_pipelines",
    start_date=datetime(2026, 12, 1, tz=UTC),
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
def recon_pipelines():

    @task()
    def gen_and_ingestion(**context):
        from spark_jobs.gen_and_ingestion_runner import run_daily_ingestion

        gen_ingestion = run_daily_ingestion(target_date=context["ds"])

        return gen_ingestion


recon_pipelines()
