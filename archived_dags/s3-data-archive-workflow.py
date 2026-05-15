import boto3
from airflow import DAG
from airflow.providers.amazon.aws.operators.datasync import DataSyncOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.python_operator import PythonOperator
from datetime import datetime
from custom.common.email_alert import email_alert


# get boto3 client for required service
def _get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


client = _get_boto_client('ssm')
env_param = client.get_parameter(Name='env', WithDecryption=True)
env_value = env_param.get('Parameter').get('Value')
snowflake_task = f'snowflake-s3-data-sync-{env_value}-task'
dataroma_task = f'datorama-s3-data-sync-{env_value}-task'
transunion_task = f'transunion-s3-data-sync-{env_value}-task'
glue_job = f'snowflake-s3-data-deletion-{env_value}-invh'
snowflake_s3 = {'--SOURCE_BUCKET_NAME': f"snowflake-datalake-{env_value}-invh"}
dataroma_s3 = {'--SOURCE_BUCKET_NAME': f"ih-datorama-{env_value}"}
transunion_s3 = {'--SOURCE_BUCKET_NAME': f"ih-transunion-{env_value}"}


# get arns for datasync tasks and push them to xcom
def get_datasync_arns(**kwargs):
    client = _get_boto_client('datasync')
    response = client.list_tasks()
    for l in response['Tasks']:
        if l['Name'] == snowflake_task:
            kwargs['ti'].xcom_push(
                key='snowflake_datasync_arn',
                value=l['TaskArn']
                )
        elif l['Name'] == dataroma_task:
            kwargs['ti'].xcom_push(
                key='dataroma_datasync_arn',
                value=l['TaskArn']
                )
        elif l['Name'] == transunion_task:
            kwargs['ti'].xcom_push(
                key='transunion_datasync_arn',
                value=l['TaskArn'])


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2022, 4, 27, 0, 0, 0),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    's3-data-archive-workflow',
    schedule_interval=None,
    default_args=default_args,
    max_active_runs=1,
    catchup=False
)

get_datasync_arns = PythonOperator(
        task_id='get_datasync_arns',
        python_callable=get_datasync_arns,
        dag=dag,
        on_failure_callback=email_alert
    )

snowflake_s3_sync = DataSyncOperator(
    task_id='snowflake_s3_sync',
    task_arn="{{ti.xcom_pull(key='snowflake_datasync_arn')}}",
    on_failure_callback=email_alert,
    dag=dag
)

dataroma_s3_sync = DataSyncOperator(
    task_id='dataroma_s3_sync',
    task_arn="{{ti.xcom_pull(key='dataroma_datasync_arn')}}",
    on_failure_callback=email_alert,
    dag=dag
)

transunion_s3_sync = DataSyncOperator(
    task_id='transunion_s3_sync',
    task_arn="{{ti.xcom_pull(key='transunion_datasync_arn')}}",
    on_failure_callback=email_alert,
    dag=dag
)

snowflake_s3_delete = GlueJobOperator(
    task_id='snowflake_s3_delete',
    job_name=glue_job,
    script_args=snowflake_s3,
    on_failure_callback=email_alert,
    dag=dag
)

dataroma_s3_delete = GlueJobOperator(
    task_id='dataroma_s3_delete',
    job_name=glue_job,
    script_args=dataroma_s3,
    on_failure_callback=email_alert,
    dag=dag
)

transunion_s3_delete = GlueJobOperator(
    task_id='transunion_s3_delete',
    job_name=glue_job,
    script_args=transunion_s3,
    on_failure_callback=email_alert,
    dag=dag
)

get_datasync_arns >> [snowflake_s3_sync, dataroma_s3_sync, transunion_s3_sync]
snowflake_s3_sync >> snowflake_s3_delete
dataroma_s3_sync >> dataroma_s3_delete
transunion_s3_sync >> transunion_s3_delete
