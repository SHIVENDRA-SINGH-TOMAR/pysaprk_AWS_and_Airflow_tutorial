from airflow import DAG 
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator

from airflow.sdk import Param
import logging 
logger = logging.getLogger(__name__)
from datetime import datetime

def print_params(**context):
    params = context['params']
    logger.info(f'The env is : {params['env']} and batch size is {params['batch_size']}')
    #print(f'The env is : {params['env']} and batch size is ')
    
    
with DAG (
    dag_id = 'params_basic_dag',
    start_date = datetime(2026,1,1),
    schedule = None,
    catchup = False,
    params = {
        'env' : Param('dev', type='string', enum=['dev', 'qa', 'prod']),
        'batch_size': Param(100, type='integer', minimum=1, maximum=1000)
    },
    tags = ['basic', 'params']
    
) as dag :
    
    start = EmptyOperator(task_id = 'start')
    
    show = PythonOperator(
        task_id = 'show_params',
        python_callable = print_params
    )
    
    end = EmptyOperator(task_id = 'end')
    
    
    start >> show >> end