import pendulum
from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

def say_hello():
    print(f'Airflow is working! Python operator executed..')
    

with DAG (
    dag_id = 'test_airflow_setup',
    schedule = '@daily',
    start_date = datetime(2026,1,1),
    catchup = False,
    tags =['test']
    ) as dag:
        
        start = EmptyOperator(task_id = 'start')
        
        run_python = PythonOperator(
            task_id = 'say_hello_task',
            python_callable=say_hello,
        )
        
        
        end = EmptyOperator(task_id = 'end')
        
        
        start >> run_python >> end