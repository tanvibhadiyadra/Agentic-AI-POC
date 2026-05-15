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

session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
environment = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Ingestor-GlueJob'
# script location
sdlf_script_location = f"s3://invh-sdlf-{environment}-us-east-1-{account_id}-artifactory/media-jobs/"


dag = DAG(
    'sdlf-dataengg-media-workflow-adhoc',
    default_args=default_args,
    catchup=False,
    params={"p_override_extract_partition": 'NA',
            "p_override_extract_partition_value": 'NA',
            "p_dataset": 'NA',
            "p_target_extract_column": 'NA'
            }
)


start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)

dataset = '{{ dag_run.conf["p_dataset"] if dag_run else "N" }}'


sdlf_glue_job_task_media_metadata = GlueJobOperator(
    task_id='sdlf_glue_job_task_media_metadata',
    job_name='sdlf-dataengg-media_metadata',
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":  f"invh_sdlf_{environment}_dataengg_curated_db",
                 "--p_media_bucket_name": f"aws-datalake-raw-{environment}-us-east-1-{account_id}-invh",
                 "--p_media_key": f"unstructured/images/dataengg/{dataset}/",
                 "--p_media_metadata_table": f"{dataset}_media_metadata",
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database": f"invh_sdlf_{environment}_dataengg_transformed_db",
                 "--p_transformed_output_bucket": f"aws-datalake-transformed-{environment}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":  f"structured/dataengg/{dataset}_media_metadata/",
                 "--p_transformed_table": f"{dataset}",
                 "--p_override_extract_partition": '{{ dag_run.conf["p_override_extract_partition"] if dag_run else "N" }}',
                 "--p_override_extract_partition_value": '{{ dag_run.conf["p_override_extract_partition_value"] if dag_run else "NA" }}',
                 "--p_target_extract_column": '{{ dag_run.conf["p_target_extract_column"] if dag_run else "N" }}'},
    dag=dag
)


start_media = DummyOperator(task_id='start_media',  dag=dag)


end_media = DummyOperator(task_id='end_media',  dag=dag)

start >> start_media >> sdlf_glue_job_task_media_metadata >> end_media >> end
