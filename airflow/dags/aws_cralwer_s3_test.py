from datetime import datetime
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.sensors.glue_crawler import GlueCrawlerSensor
from airflow.providers.amazon.aws.operators.s3 import S3ListOperator

CRAWLER_NAME = "silver_crawler"      # Replace with your actual Glue Crawler name
S3_BUCKET = "databricks-bucket-mumbai"          # Optional: S3 bucket for connection test

with DAG(
    dag_id="test_aws_crawler_and_s3",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["aws", "test"],
) as dag:

    # 1. Test S3 connection (optional, can delete if not needed)
    list_s3 = S3ListOperator(
        task_id="list_s3_objects",
        bucket=S3_BUCKET,
        aws_conn_id="aws_default",
    )

    # 2. Trigger Glue Crawler
    start_crawler = GlueCrawlerOperator(
        task_id="start_glue_crawler",
        config={"Name": CRAWLER_NAME},
        aws_conn_id="aws_default",
        wait_for_completion=False,  # Don't block here; let the Sensor below monitor
    )

    # 3. Wait for Crawler to finish
    wait_crawler = GlueCrawlerSensor(
        task_id="wait_for_crawler",
        crawler_name=CRAWLER_NAME,
        aws_conn_id="aws_default",
        poke_interval=30,
        timeout=600,
    )

    list_s3 >> start_crawler >> wait_crawler