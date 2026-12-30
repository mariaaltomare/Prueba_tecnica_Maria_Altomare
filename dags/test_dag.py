from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.models.baseoperator import BaseOperator, cross_downstream

class TimeDiff(BaseOperator):
    def __init__(self, *, diff_date: datetime, **kwargs):
        super().__init__(**kwargs)
        self.diff_date = diff_date

    def execute(self, context):
        reference_date = self.diff_date
        if reference_date.utcoffset() is None:
            reference_date = reference_date.replace(tzinfo=timezone.utc)

        now = datetime.now(timezone.utc)
        difference = now - reference_date
        self.log.info("Tiempo transcurrido desde %s: %s", reference_date, difference)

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
time_diff = TimeDiff(
    task_id="time_diff",
    diff_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    dag=dag,
)

even_tasks >> time_diff >> end