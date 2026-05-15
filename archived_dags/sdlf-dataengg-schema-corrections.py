from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
from airflow.operators.dummy_operator import DummyOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'email': 'vivek.bodapothula@invitationhomes.com',
    'email_on_failure': True
}

dag = DAG(
    'sdlf-dataengg-drop',
    default_args=default_args,
    catchup=False,
    params={"p_table_name": 'NA',
            "p_database_transformed": 'NA',
            "p_database_curated": 'NA'}
    )
#  dependencies  used in the DAG
session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
environment = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Transformed-GlueJob'

start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)

# GlueJobOperator which triggers glue job
sdlf_utility_drop_utility = GlueJobOperator(
    task_id='sdlf_utility_drop_utility',
    job_name=f'datalake-sdlf-table-drop-{environment}-invh',
    script_args={"--enable-glue-datacatalog": 'true',
                 "--job-bookmark-option": 'job-bookmark-disable',
                 "--enable-metrics": 'True',
                 "--database_transformed":
                 '{{ dag_run.conf["p_database_transformed"]'
                 + 'if dag_run else "NA" }}',
                 "--database_curated": '{{ dag_run.conf["p_database_curated"]'
                 + 'if dag_run else "NA" }}',
                 "--table": '{{ dag_run.conf["p_table_name"]'
                 + 'if dag_run else "NA" }}',
                 "--additional-python-modules": 'awswrangler==2.4.0'},
    dag=dag
)

start >> sdlf_utility_drop_utility >> end
