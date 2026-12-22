from airflow import DAG
from datetime import datetime , timedelta
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator
import random


def flaky_task():
    if random.random() > 0.7:
        raise Exception("task failure")
    print('Succeeded!!!!!!')


def failure_callback():
    print(f'Tassk failed after all retries : {context['ti'].task_id}')
    

with DAG (
    dag_id = 'retry_and_failure_callback',
    start_date = datetime(2026,1,1),
    schedule = None,
    catchup = False,
    default_args= {
        'retries': 3,
        'retry_delay': timedelta(seconds=5),
        'on_failure_callback' : failure_callback
    }
) as dag:
    
    
    flaky = PythonOperator(
        task_id = 'flaky',
        python_callable = flaky_task
    )


    after_flaky = EmptyOperator(task_id = 'after_flaky')
    
    
    flaky >> after_flaky