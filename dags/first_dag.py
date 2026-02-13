from datetime import date, datetime, timedelta
from email.policy import default
from math import log
from airflow import DAG
from airflow.operators.python import PythonOperator
import logging

# Argumen default
default_args = {
    'owner' : 'sensor_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 10),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# Python Function
def print_hello():
    logging.info("Hello from airflow DAG! Airflow running pretty well")
    return "Hello World"

# Definition DAG
with DAG(
    'hello_world_sensor',
    default_args=default_args,
    description='Simple DAG for Airflow test',
    schedule_interval='@once',
    catchup=False,
    tags=['test'],
) as dag:
    # Task for running Python function
    hello_task = PythonOperator(
        task_id='print_hello',
        python_callable=print_hello
    )