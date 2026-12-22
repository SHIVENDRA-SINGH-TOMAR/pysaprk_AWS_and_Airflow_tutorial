from airflow import DAG 
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime


def produce(**context):
    data = {'user': 'alice', 'count': 43}
    task_instance = context['ti']
    task_instance.xcom_push(key = 'data', value = data)
    print('Data produced')
    
def print_context(**context):
    print('context_value', context['ti'])
    
def consume(**context):
    task_instance = context['ti']
    data = task_instance.xcom_pull(key='data', task_ids = 'produce_data')
    print('Data is consuemd!!!!!!')
    print(data)

with DAG (
    dag_id = 'basic_xcom_dag',
    start_date = datetime(2026,1,1),
    schedule = None,
    catchup = False,
    tags = ['basic', 'test', 'xcom']
) as dag:
    
    produce_data = PythonOperator(task_id = 'produce_data',
        python_callable = produce)
        
    print_context = PythonOperator(task_id = 'print_context',
        python_callable = print_context)
        
    consume_data = PythonOperator(task_id = 'consume_data',
        python_callable = consume)
        
        
    produce_data >> print_context >>consume_data
