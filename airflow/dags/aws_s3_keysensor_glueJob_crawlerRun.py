from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerRunOperator
from datetime import datetime

with DAG (
    dag_id = 'aws_S3_KeySensor_glueJobOperator_GlueCrawlerRunOperator',
    start_date = datetime(2026,1,1),
    schedule = None,
    catchup = False
    
) as dag:
    
    file_watcher = S3KeySensor(
        task_id = 'file_watcher',
        bucket_key = 's3://databricks-bucket-mumbai/raw_data/expense_data.csv',
        bucket_name = None,  # if bucket_key is having full name with S3:\\ then it should be None
        deferrable = True,  #asyncronously check the file on every poke_interval time till timeout time
        aws_conn_id = 'aws_default',
        region_name = 'ap-south-1',
        poke_interval = 10,
        timeout = 60*60
        
    )
    
    bronze_extract = GlueJobOperator(
        task_id = 'extract_to_bronze',
        job_name = 'airflow_raw_to_bronze',  # name of the glue job,
        wait_for_completion = True, # whether to wait for job run completion,
        #deferrable = True,
        aws_conn_id = 'aws_default',
        region_name = 'ap-south-1',
        job_poll_interval = 10,        ## if deferrable False then check the status of job in every 10 seconds
        waiter_delay = 10, # check every 10 seconds when deferrable True means check asynchronuosly
        waiter_max_attempts = 20
    )
    
    bronze_crawler = GlueCrawlerRunOperator(
        task_id = 'bronze_crawler',
        crawler_name = 'ariflow_bronze_cralwer',
        aws_conn_id = 'aws_default',
        region_name = 'ap-south-1',
        wait_for_completion = True,
        #deferrable = False,
        poll_interval = 10
    )
    
    
    file_watcher >> bronze_extract >> bronze_crawler