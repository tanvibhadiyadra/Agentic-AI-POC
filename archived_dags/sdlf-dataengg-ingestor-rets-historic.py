#########################################################################
# The Airflow DAG is used to orchestrate the RETS
# DAG is Scheduled one and triggers the glue job
# this DAG will ingest and transform the data
# One time call - historical data
#########################################################################
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
import json
import logging
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert

default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'sdlf-dataengg-ingestor-rets-historic',
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert
)

session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Ingestor-GlueJob'
sdlf_glue_job_name = f"sdlf-dataengg-ingestor-rets-client-{env}-invh"
TABLE = 'sdlf_invh_ingestion_run_stats'


start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)


def get_latest_successful_item_for_dataset(dataset_id):
    dynamodb = boto3.client('dynamodb', region_name='us-east-1')
    SQL = 'SELECT pk, sk, status, '\
        'target_s3_path FROM {} WHERE pk = ? AND'\
        ' status = ? ORDER BY sk DESC'.format(
            TABLE)
    resp = dynamodb.execute_statement(Statement=SQL, Parameters=[
                                      {'S': dataset_id}, {'S': 'success'}])
    items = resp['Items']
    return items[0]


# calling rest sell glue ingestion job for historical data
sdlf_glue_job_task_rdsh = GlueJobOperator(
    task_id='sdlf_glue_job_task_rdsh',
    job_name=sdlf_glue_job_name,
    script_args={
        "enable-glue-datacatalog": 'True',
        "--p_table_name": 'sdlf_invh_ingestion_config_store',
        "--p_run_date_hour_override": 'Y',
        "--TASK_ID": 'sdlf_glue_job_task_rdsh',
        "--DAG_ID": dag.dag_id,
        "--p_run_date_hour": 'NA',
        "--p_mls_extract_id": 'rdsh'},
    dag=dag,
    on_failure_callback=email_alert
)


# calling rest rent glue ingestion job for historical data
sdlf_glue_job_task_rdrh = GlueJobOperator(
    task_id='sdlf_glue_job_task_rdrh',
    job_name=sdlf_glue_job_name,
    script_args={
        "enable-glue-datacatalog": 'True',
        "--p_table_name": 'sdlf_invh_ingestion_config_store',
        "--p_run_date_hour_override": 'Y',
        "--TASK_ID": 'sdlf_glue_job_task_rdrh',
        "--DAG_ID": dag.dag_id,
        "--p_run_date_hour": 'NA',
        "--p_mls_extract_id": 'rdrh'},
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
    op_kwargs={"datasetid": 'rdsh'},
    dag=dag,
    on_failure_callback=email_alert
)
invoke_lambda_rdr = PythonOperator(
    task_id="invoke_lambda_rdr",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'rdrh'},
    dag=dag,
    on_failure_callback=email_alert
)


start >> sdlf_glue_job_task_rdsh
sdlf_glue_job_task_rdsh >> invoke_lambda_rds
invoke_lambda_rds >> sdlf_glue_job_task_rdrh
sdlf_glue_job_task_rdrh >> invoke_lambda_rdr >> end
