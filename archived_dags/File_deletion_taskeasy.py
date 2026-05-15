from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
import boto3
from datetime import timedelta
from custom.common.email_alert import email_alert
from airflow.models import Variable
from airflow.operators.dummy import DummyOperator

# Define the default arguments for the DAG
default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

# Define the DAG
dag = DAG(
    'delete_file_in_s3_taskeasy',
    default_args=default_args,
    schedule_interval='@once',
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)

# Function to delete file in s3 taskeasy folder


def delete_file_in_s3_task(bucket_name, subfolder, filename, **kwargs):
    s3 = boto3.client('s3')
    response = s3.delete_object(
        Bucket=bucket_name, Key=f"{subfolder}/{filename}")
    print(response)


def get_param_value(ssm_client, name):
    get_param = ssm_client.get_parameter(Name=name, WithDecryption=True)
    return get_param.get('Parameter').get('Value')


filename = Variable.get("filename")


start_load = DummyOperator(
    task_id='start_load',
    dag=dag
)

ssm_client = boto3.client('ssm', region_name='us-east-1')
env = get_param_value(ssm_client, 'env')
print(env)

if env == 'dev':
    delete_file_in_s3 = PythonOperator(
        task_id='delete_file_in_s3',
        python_callable=delete_file_in_s3_task,
        op_kwargs={'bucket_name': 'snowflake-datalake-dev-invh',
                   'subfolder': 'taskeasy',
                   'filename': filename
                   },
        dag=dag
    )
elif env == 'prod':
    delete_file_in_s3 = PythonOperator(
        task_id='delete_file_in_s3',
        python_callable=delete_file_in_s3_task,
        op_kwargs={'bucket_name': 'snowflake-datalake-prod-invh',
                   'subfolder': 'taskeasy',
                   'filename': filename
                   },
        dag=dag
    )
else:
    delete_file_in_s3 = PythonOperator(
        task_id='delete_file_in_s3',
        python_callable=delete_file_in_s3_task,
        op_kwargs={'bucket_name': 'snowflake-datalake-qa-invh',
                   'subfolder': 'taskeasy',
                   'filename': filename
                   },
        dag=dag
    )

start_load >> delete_file_in_s3
