from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.dummy import DummyOperator


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(1900, 1, 1, tzinfo=timezone.utc),
    "retries": 1,
    "retry_delay": timedelta(seconds=5),
}

dag = DAG(
    dag_id="test",
    default_args=default_args,
    schedule="0 3 * * *",
    catchup=False,
)

start = DummyOperator(task_id="start", dag=dag)
end = DummyOperator(task_id="end", dag=dag)

start >> end