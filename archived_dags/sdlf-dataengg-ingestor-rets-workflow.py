######################################################################
# The Airflow DAG is used to orchestrate the RETS Dallas API
# DAG is Scheduled daily and triggers the only ingestion glue job
######################################################################

import logging
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
import json
from airflow.operators.dummy_operator import DummyOperator
from datetime import timedelta
from custom.common.email_alert import email_alert

default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

# default argument for the required job
session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Ingestor-GlueJob'
sdlf_glue_job_name = f"sdlf-dataengg-ingestor-rets-client-{env}-invh"
TABLE = 'sdlf_invh_ingestion_run_stats'


dag = DAG(
    'sdlf-dataengg-ingestor-rets-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


def get_latest_successful_item_for_dataset(dataset_id):
    dynamodb = boto3.client('dynamodb', region_name='us-east-1')
    SQL = 'SELECT pk, sk, status, '\
        ' target_s3_path FROM {} WHERE pk = ?'\
        ' AND status = ? ORDER BY sk DESC'.format(TABLE)
    resp = dynamodb.execute_statement(
        Statement=SQL, Parameters=[
            {'S': dataset_id}, {'S': 'success'}])
    items = resp['Items']
    return items[0]


start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)

# calling rest sell glue ingestion job
sdlf_glue_job_task_rets_sell = GlueJobOperator(
    task_id='sdlf_glue_job_task_rets_sell',
    job_name=sdlf_glue_job_name,
    script_args={
        "enable-glue-datacatalog": 'True',
        "--p_table_name": 'sdlf_invh_ingestion_config_store',
        "--p_run_date_hour_override": 'N',
        "--TASK_ID": 'sdlf_glue_job_task_rets_sell',
        "--DAG_ID": dag.dag_id,
        "--p_run_date_hour": 'NA',
        "--p_mls_extract_id": 'rds'},
    dag=dag,
    on_failure_callback=email_alert
)

# calling rest rent glue ingestion job
sdlf_glue_job_task_rets_rent = GlueJobOperator(
    task_id='sdlf_glue_job_task_rets_rent',
    job_name=sdlf_glue_job_name,
    script_args={
        "enable-glue-datacatalog": 'True',
        "--p_table_name": 'sdlf_invh_ingestion_config_store',
        "--p_run_date_hour_override": 'N',
        "--TASK_ID": 'sdlf_glue_job_task_rets_rent',
        "--DAG_ID": dag.dag_id,
        "--p_run_date_hour": 'NA',
        "--p_mls_extract_id": 'rdr'},
    dag=dag,
    on_failure_callback=email_alert
)


def invoke_lambda(datasetid, **kwargs):
    ret_val = get_latest_successful_item_for_dataset(datasetid)
    key = ret_val['target_s3_path']['S']
    a = key.split('/')
    team = a[1]
    dataset = a[2]
    payload = {
        "bucket":
        f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
        "key": key,
        "size": "NA",
        "team": team,
        "dataset": dataset
    }
    payload = json.dumps(payload)
    lambda_client = boto3.client('lambda', region_name='us-east-1')
    response_1 = lambda_client.invoke(
        FunctionName='sdlf-routing', InvocationType='RequestResponse',
        Payload=payload)
    logging.info(response_1)


invoke_lambda_rds = PythonOperator(
    task_id="invoke_lambda_rds",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'rds'},
    dag=dag,
    on_failure_callback=email_alert
)
invoke_lambda_rdr = PythonOperator(
    task_id="invoke_lambda_rdr",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'rdr'},
    dag=dag,
    on_failure_callback=email_alert
)

start >> sdlf_glue_job_task_rets_sell
sdlf_glue_job_task_rets_sell >> invoke_lambda_rds
invoke_lambda_rds >> sdlf_glue_job_task_rets_rent
sdlf_glue_job_task_rets_rent >> invoke_lambda_rdr >> end
