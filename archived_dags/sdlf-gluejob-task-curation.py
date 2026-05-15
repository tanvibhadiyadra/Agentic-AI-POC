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
    'sdlf-dataengg-ingestor-mfds-curation', 
    default_args=default_args, 
    catchup=False
    )

session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
environment = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Ingestor-GlueJob'
sdlf_glue_job_name =  'sdlf-dataengg-transformed-to-curated'
sdlf_script_location = f"s3://invh-sdlf-{environment}-us-east-1-{account_id}-artifactory/ingestion-jobs/" #script location


start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)


sdlf_glue_job_task_mfds_curation = GlueJobOperator(
    task_id = 'sdlf_glue_job_task_mfds_curation',
    job_name =sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog":'True',
                    "--p_curation_config_table":'sdlf_invh_curation_sql_store',
                    "--p_extract_id":'mfds',
                    "--p_partition_date_hr":'202206271754'},
    dag=dag
)



#datasets = ['madr','mads','mmdr','mmds','mpdr','mpds','mfds','mfdr']
start_mfds_curation = DummyOperator(task_id='start_mfds_curation',  dag=dag)


end_mfds_curation = DummyOperator(task_id='end_mfds_curation',  dag=dag)


# start>>[sdlf_glue_job_task_madr>>invoke_lambda_madr,sdlf_glue_job_task_mads>>invoke_lambda_mads,sdlf_glue_job_task_mmdr>>invoke_lambda_mmdr,sdlf_glue_job_task_mmds>>invoke_lambda_mmds,sdlf_glue_job_task_mpdr>>invoke_lambda_mpdr,sdlf_glue_job_task_mpds>>invoke_lambda_mpds,sdlf_glue_job_task_mfds>>invoke_lambda_mfds,sdlf_glue_job_task_mfdr>>invoke_lambda_mfdr]>>end
start>>start_mfds_curation>>sdlf_glue_job_task_mfds_curation>>end_mfds_curation>>end