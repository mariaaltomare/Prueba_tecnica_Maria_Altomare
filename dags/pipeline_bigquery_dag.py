from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)


with DAG(
    dag_id="pipeline_bigquery",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="0 3 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    template_searchpath=["/opt/airflow/pipeline/sql"],
) as dag:
    cargar_posts = BashOperator(
        task_id="cargar_posts",
        bash_command="python /opt/airflow/pipeline/load_posts.py",
    )

    transformar_posts = BigQueryInsertJobOperator(
        task_id="transformar_posts",
        project_id="prueba-tecnica-pipeline-519316",
        location="EU",
        gcp_conn_id="google_cloud_default",
        configuration={
            "query": {
                "query": "{% include 'transform.sql' %}",
                "useLegacySql": False,
            },
        },
    )

    cargar_posts >> transformar_posts