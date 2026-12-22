from airflow import DAG
from datetime import datetime 
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator

l = [i*2 for i in range(10)]

def print_lists():
    l = [i*2 for i in range(10)]
    print(l)

with DAG(
    dag_id = 'python_operator_test',
    start_date = datetime(2026,1,1),
    schedule = None,
    catchup = False,
    tags = ['test', 'python']
    ) as dag:
    
        start = EmptyOperator(task_id = 'start')
        
        
        print_list = PythonOperator(
            task_id = 'print_list',
            python_callable = print_lists,
        )
        
        
        
        
        
        end = EmptyOperator(task_id = 'end')
        
        start >>  print_list  >> end 