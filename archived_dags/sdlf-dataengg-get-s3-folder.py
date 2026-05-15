from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
import boto3
import json
from airflow.operators.dummy_operator import DummyOperator
from airflow.models import Variable

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'email': 'enterprisedatatechnology@invitationhomes.com',
    'email_on_failure': True
}

dag = DAG(
    'sdlf-dataengg-get-s3-folder',
    default_args=default_args,
    catchup=False,
    params={"p_dataset": 'NA'}
    )

#  dependencies  used in the DAG
session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
environment = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Transformed-GlueJob'
sdlf_glue_job_name = 'sdlf-dataengg-raw-to-transformed'
bucket_name = f"aws-datalake-raw-{environment}-us-east-1-{account_id}-invh"
dataset = '{{ dag_run.conf["p_dataset"] if dag_run else "NA" }}'


start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)

#  Method which call the s3 bucket and set's
#  the folder name in variable as LIST


def read_s3(**kwargs):
    paginator = boto3.client('s3').get_paginator('list_objects')
    folders = []
    dataset = kwargs['dataset']
    iterator = paginator.paginate(Bucket=bucket_name,
                                  Prefix=f'structured/dataengg/{dataset}'
                                  + '/processed/',
                                  Delimiter='/', PaginationConfig={'PageSize':
                                                                   None})
    for response_data in iterator:
        prefixes = response_data.get('CommonPrefixes', [])
        for prefix in prefixes:
            prefix_name = prefix['Prefix']
            if prefix_name.endswith(''):
                folders.append(prefix_name.rstrip('/')[-13:])
    print("folders:", folders)
    Variable.set("directory_list", json.dumps(folders))

#  pythonOperator to call read_s3 method


get_s3_data = PythonOperator(
    task_id='get_s3_data',
    python_callable=read_s3,
    op_kwargs={"dataset": dataset},
    provide_context=True,
    dag=dag)

start >> get_s3_data >> end
