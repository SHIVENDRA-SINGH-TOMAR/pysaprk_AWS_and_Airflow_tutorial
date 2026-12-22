from airflow import DAG
from datetime import datetime 
from airflow.providers.standard.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator
import random

def decide_branch():
    value = random.random()
    print(f'Random value :: {value}')
    return 'high' if value > 0.5 else 'low'

with DAG(
    dag_id = 'conditional_branch',
    start_date = datetime(2026,1,1),
    schedule = None,
    catchup = False,
    tags =['basic', 'branch', 'contitional']
) as dag:
    
    
    check_value = BranchPythonOperator(
        task_id = 'check_value',
        python_callable = decide_branch
    )
    
    high = EmptyOperator(task_id = 'high')
    low = EmptyOperator(task_id = 'low')
    
    join = EmptyOperator(task_id = 'join_task')
    
    
    check_value >> [high, low]
    high >> join
    low >> join