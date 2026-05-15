import boto3
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from datetime import datetime
from custom.common.email_alert import email_alert


# get boto3 client for required service
def _get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


client = _get_boto_client('ssm')
env_param = client.get_parameter(Name='env', WithDecryption=True)
env_value = env_param.get('Parameter').get('Value')
glue_job = f'snowflake-s3-data-deletion-{env_value}-invh'

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2022, 4, 27, 0, 0, 0),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    's3-data-delete-workflow',
    schedule_interval=None,
    default_args=default_args,
    max_active_runs=1,
    catchup=False
)

s3_delete = GlueJobOperator(
    task_id='s3_delete',
    job_name=glue_job,
    script_args={'--SOURCE_BUCKET_NAME': "{{ dag_run.conf['s3_bucket'] }}"},
    on_failure_callback=email_alert,
    dag=dag
)

s3_delete
