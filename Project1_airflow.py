from airflow import DAG
from airflow.decorators import task
from datetime import datetime, timedelta

from databricks.sdk import WorkspaceClient


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5)
}


with DAG(
    dag_id="ecommerce_medallion_pipeline",
    default_args=default_args,
    description="E-commerce Bronze Silver Gold pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=[
        "ecommerce",
        "databricks",
        "pyspark",
        "delta-lake"
    ]
) as dag:

    @task
    def run_databricks_pipeline():

        w = WorkspaceClient()

        run = w.jobs.run_now(
            job_id=123456
        )

        return run.run_id


    run_databricks_pipeline()