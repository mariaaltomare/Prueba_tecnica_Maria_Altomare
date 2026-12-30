from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.models.baseoperator import cross_downstream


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

task_count = 6
tasks = [
    DummyOperator(task_id=f"task_{number}", dag=dag)
    for number in range(1, task_count + 1)
]

odd_tasks = tasks[::2]
even_tasks = tasks[1::2]

start >> odd_tasks
cross_downstream(odd_tasks, even_tasks)
even_tasks >> end