from datetime import timedelta
from custom.common.email_alert import email_alert
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
import json
import logging
from airflow.operators.dummy_operator import DummyOperator

default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Ingestor-GlueJob'
sdlf_glue_job_name = 'sdlf-dataengg-ingestor'
TABLE = 'sdlf_invh_ingestion_run_stats'


dag = DAG(
    'one-time-sdlf-dataengg-ingestor-missing-miami-sale-workflow',
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


def get_latest_successful_item_for_dataset(dataset_id):
    dynamodb = boto3.client('dynamodb', region_name='us-east-1')
    SQL = '''SELECT pk, sk, status, target_s3_path FROM {} WHERE pk = ? AND
            status = ? ORDER BY sk DESC'''.format(
        TABLE)
    resp = dynamodb.execute_statement(Statement=SQL, Parameters=[
                                      {'S': dataset_id}, {'S': 'success'}])
    items = resp['Items']
    return items[0]


sdlf_glue_job_task_mmds = GlueJobOperator(
    task_id='sdlf_glue_job_task_mmds',
    job_name=sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'Y',
                 "--p_run_date_hour": '2022-12-01T00:00:00.000000',
                 "--p_mls_extract_id": 'mmds',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_mmds'},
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
        "bucket": f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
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
    logging.info('response_1 ')
    logging.info(response_1)


invoke_lambda_mmds = PythonOperator(
    task_id="invoke_lambda_mmds",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'mmds'},
    dag=dag,
    on_failure_callback=email_alert
)


start_mmds = DummyOperator(task_id='start_mmds', dag=dag)

end_mmds = DummyOperator(task_id='end_mmds', dag=dag)


start_mmds >> sdlf_glue_job_task_mmds >> invoke_lambda_mmds >> end_mmds
