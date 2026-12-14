from __future__ import annotations

import pendulum
from datetime import timedelta

from airflow.models.dag import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="simple_tutorial",
    description="A simple tutorial DAG",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule=timedelta(days=1),
    catchup=False,
    tags=["example"],
) as dag:
    # Task 1: Prints the date
    t1 = BashOperator(
        task_id="print_date",
        bash_command="date",
    )

    # Task 2: Sleeps for 5 seconds and retries 3 times if it fails
    t2 = BashOperator(
        task_id="sleep",
        depends_on_past=False,
        bash_command="sleep 5",
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    # Define the dependency: t1 runs before t2
    t1 >> t2
