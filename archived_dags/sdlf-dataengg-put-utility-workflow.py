from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import *
import boto3
import logging
import json
from airflow.operators.dummy_operator import DummyOperator

default_args = {
'owner': 'airflow',
'depends_on_past': False,
'start_date': airflow.utils.dates.days_ago(1),
'provide_context': True,
'retries': 0,
'email': 'praveen.vaddimgunta@invitationhomes.com',
'email_on_failure': True
}

dag = DAG(
    'sdlf-dataengg-put-utility-workflow', 
    default_args=default_args, 
    catchup=False, 
    # schedule_interval='@daily' #calling daily at 1 AM
    params={"p_dynamo_table_name": 'NA',
            "p_fq_data_file": 'NA'}
    )

session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
environment = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Ingestor-GlueJob'
sdlf_script_location = 's3://invh-sdlf-{environment}-us-east-1-{account_id}-artifactory/utility-jobs' #script location

start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)


sdlf_utility_glue_job_task_put_utility = GlueJobOperator(
    task_id = 'sdlf_utility_glue_job_task_put_utility',
    job_name ='sdlf-dataengg-dynamodb_put_utility',
    script_args={"enable-glue-datacatalog":'True',
                    "--job-bookmark-option" : 'job-bookmark-disable',
                    "--enable-metrics"  :'True',
                    "--p_fq_data_file" : '{{ dag_run.conf["p_fq_data_file"] if dag_run else "NA" }}',
                    "--p_dynamo_table_name" : '{{ dag_run.conf["p_dynamo_table_name"] if dag_run else "NA" }}',
                    "--additional-python-modules" : 'awswrangler==2.4.0'},
    dag=dag
)

start>>sdlf_utility_glue_job_task_put_utility>>end