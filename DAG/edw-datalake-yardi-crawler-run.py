import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from botocore.exceptions import ClientError
from custom.common.email_alert import email_alert
import pendulum


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-datalake-yardi-crawler-run',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    on_failure_callback=email_alert)


# start yardi-dbo-crawler which will update the metadata
def run_crawler():
    client = boto3.client('glue', region_name='us-east-1')
    glueCrawler = 'yardi-dbo-crawler'
    try:
        response = client.start_crawler(Name=glueCrawler)
        logging.info(response)
        logging.info('Crawler task complete')
    except ClientError as e:
        raise Exception("boto3 client error in start_a_crawler: " + e.__str__())
    except Exception as e:
        raise Exception("Unexpected error in start_a_crawler: " + e.__str__())


start_crawler = DummyOperator(
    task_id='start_crawler',
    dag=dag
)

run_crawler = PythonOperator(
    task_id='run_crawler',
    python_callable=run_crawler,
    provide_context=True,
    dag=dag
)

end_crawler = DummyOperator(
    task_id='end_crawler',
    dag=dag
)

# execution flow
start_crawler >> run_crawler >> end_crawler
