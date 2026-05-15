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
    'sdlf-dataengg-ingestor-mfdr-1',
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
sdlf_glue_job_name = 'sdlf-dataengg-ingestor'
# script location
sdlf_script_location = f"s3://invh-sdlf-{environment}-us-east-1-{account_id}-artifactory/ingestion-jobs/"
TABLE = 'sdlf_invh_ingestion_run_stats'


def get_latest_successful_item_for_dataset(dataset_id):
    dynamodb = boto3.client('dynamodb', region_name='us-east-1')
    SQL = 'SELECT pk, sk, status, target_s3_path FROM {} WHERE pk = ? AND status = ? ORDER BY sk DESC'.format(
        TABLE)
    resp = dynamodb.execute_statement(Statement=SQL, Parameters=[
                                      {'S': dataset_id}, {'S': 'success'}])
    items = resp['Items']
    return items[0]


start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)


sdlf_glue_job_task_mfdr_1 = GlueJobOperator(
    task_id='sdlf_glue_job_task_mfdr_1',
    job_name=sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'mfdrh_1'},
    dag=dag
)


def invoke_lambda(datasetid, **kwargs):
    ret_val = get_latest_successful_item_for_dataset(datasetid)
    key = ret_val['target_s3_path']['S']
    a = key.split('/')
    team = a[1]
    dataset = a[2]
    print(ret_val['target_s3_path']['S'])
    payload = {
        "bucket": f"aws-datalake-raw-{environment}-us-east-1-{account_id}-invh",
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
    print('Response--->', response_1)


invoke_lambda = PythonOperator(
    task_id="invoke_lambda",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'mfdrh_1'},
    dag=dag
)

#datasets = ['madr','mads','mmdr','mmds','mpdr','mpds','mfds','mfdr']
start_mfdr_1 = DummyOperator(task_id='start_mfdr_1',  dag=dag)


end_mfdr_1 = DummyOperator(task_id='end_mfdr_1',  dag=dag)


# start>>[sdlf_glue_job_task_madr>>invoke_lambda_madr,sdlf_glue_job_task_mads>>invoke_lambda_mads,sdlf_glue_job_task_mmdr>>invoke_lambda_mmdr,sdlf_glue_job_task_mmds>>invoke_lambda_mmds,sdlf_glue_job_task_mpdr>>invoke_lambda_mpdr,sdlf_glue_job_task_mpds>>invoke_lambda_mpds,sdlf_glue_job_task_mfds>>invoke_lambda_mfds,sdlf_glue_job_task_mfdr>>invoke_lambda_mfdr]>>end
start >> start_mfdr_1 >> sdlf_glue_job_task_mfdr_1 >> invoke_lambda >> end_mfdr_1 >> end
