from datetime import timedelta
from custom.common.email_alert import email_alert
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
import json
from airflow.operators.dummy_operator import DummyOperator

default_args = {
    'owner': 'airflow',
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
# script locations
# sdlf_script_location =
# f"s3://invh-sdlf-{env}-us-east-1-{account_id}-artifactory/ingestion-jobs/"
TABLE = 'sdlf_invh_ingestion_run_stats'


dag = DAG(
    'sdlf-dataengg-ingestor-all-workflow',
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


start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)


sdlf_glue_job_task_madr = GlueJobOperator(
    task_id='sdlf_glue_job_task_madr',
    job_name=sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'madr',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_madr'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_task_mads = GlueJobOperator(
    task_id='sdlf_glue_job_task_mads',
    job_name=sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'mads',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_mads'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_task_mmdr = GlueJobOperator(
    task_id='sdlf_glue_job_task_mmdr',
    job_name=sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'mmdr',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_mmdr'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_task_mmds = GlueJobOperator(
    task_id='sdlf_glue_job_task_mmds',
    job_name=sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'mmds',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_mmds'},
    dag=dag
)

sdlf_glue_job_task_mpdr = GlueJobOperator(
    task_id='sdlf_glue_job_task_mpdr',
    job_name=sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'mpdr',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_mpdr'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_task_mpds = GlueJobOperator(
    task_id='sdlf_glue_job_task_mpds',
    job_name=sdlf_glue_job_name,
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'mpds',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_mpds'},
    dag=dag,
    on_failure_callback=email_alert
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
    print('Response--->', response_1)


invoke_lambda_madr = PythonOperator(
    task_id="invoke_lambda_madr",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'madr'},
    dag=dag,
    on_failure_callback=email_alert
)
invoke_lambda_mads = PythonOperator(
    task_id="invoke_lambda_mads",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'mads'},
    dag=dag,
    on_failure_callback=email_alert
)
invoke_lambda_mmdr = PythonOperator(
    task_id="invoke_lambda_mmdr",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'mmdr'},
    dag=dag,
    on_failure_callback=email_alert
)
invoke_lambda_mmds = PythonOperator(
    task_id="invoke_lambda_mmds",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'mmds'},
    dag=dag,
    on_failure_callback=email_alert
)
invoke_lambda_mpdr = PythonOperator(
    task_id="invoke_lambda_mpdr",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'mpdr'},
    dag=dag,
    on_failure_callback=email_alert
)
invoke_lambda_mpds = PythonOperator(
    task_id="invoke_lambda_mpds",
    python_callable=invoke_lambda,
    provide_context=True,
    op_kwargs={"datasetid": 'mpds'},
    dag=dag,
    on_failure_callback=email_alert
)


start_madr = DummyOperator(task_id='start_madr',  dag=dag)
start_mads = DummyOperator(task_id='start_mads',  dag=dag)
start_mmdr = DummyOperator(task_id='start_mmdr',  dag=dag)
start_mmds = DummyOperator(task_id='start_mmds',  dag=dag)
start_mpdr = DummyOperator(task_id='start_mpdr',  dag=dag)
start_mpds = DummyOperator(task_id='start_mpds',  dag=dag)

end_madr = DummyOperator(task_id='end_madr',  dag=dag)
end_mads = DummyOperator(task_id='end_mads',  dag=dag)
end_mmdr = DummyOperator(task_id='end_mmdr',  dag=dag)
end_mmds = DummyOperator(task_id='end_mmds',  dag=dag)
end_mpdr = DummyOperator(task_id='end_mpdr',  dag=dag)
end_mpds = DummyOperator(task_id='end_mpds',  dag=dag)

start >> [start_madr, start_mads, start_mmdr, start_mmds,
          start_mpdr, start_mpds]
start_madr >> sdlf_glue_job_task_madr >> invoke_lambda_madr >> end_madr
start_mads >> sdlf_glue_job_task_mads >> invoke_lambda_mads >> end_mads
start_mmdr >> sdlf_glue_job_task_mmdr >> invoke_lambda_mmdr >> end_mmdr
start_mmds >> sdlf_glue_job_task_mmds >> invoke_lambda_mmds >> end_mmds
start_mpdr >> sdlf_glue_job_task_mpdr >> invoke_lambda_mpdr >> end_mpdr
start_mpds >> sdlf_glue_job_task_mpds >> invoke_lambda_mpds >> end_mpds
[end_madr, end_mads, end_mmdr, end_mmds,
    end_mpdr, end_mpds] >> end
