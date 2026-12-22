from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow .providers.standard.operators.python import PythonOperator
from datetime import datetime 
import pendulum

def tranformation():
    print('transforming data')
    
 
with DAG(
    dag_id = 'basic_etl_dag',
    start_date = pendulum.datetime(2026,1,1, tz = 'Asia/Kolkata'),
    catchup = False,
    schedule = None,
    tags = ['test', 'basic', 'etl']

) as dag:
    
    extract = BashOperator(
        task_id = 'extract',
        bash_command = 'echo "extracting data"'
    )
        
    transform = PythonOperator(
        task_id = 'transform',
        python_callable = tranformation
    )
    
    load = BashOperator(
        task_id = 'load',
        bash_command = 'echo "loading data"'
    )
    
    extract >> transform >> load