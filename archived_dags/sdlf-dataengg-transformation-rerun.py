from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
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
    'sdlf-dataengg-mls-transformation',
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


start_upload_files = DummyOperator(
    task_id='StartUploadFiles', dag=dag
)
end_upload_files = DummyOperator(
    task_id='EndUploadFiles', dag=dag
)

# GlueJobOperator which takes input from variable in dag as list
# and updates each task to list to dynimically call task
a = list()
files_to_be_uploaded = Variable.get("directory_list", deserialize_json=True)
for file in files_to_be_uploaded:
    sdlf_glue_job_task_mls_transformed = GlueJobOperator(
                task_id=f"sdlf_glue_job_task_mls_transformed_{file}",
                job_name=sdlf_glue_job_name,
                script_args={"enable-glue-datacatalog": 'True',
                             "--p_raw_input_bucket": bucket_name,
                             "--p_raw_input_prefix":
                             f'structured/dataengg/{dataset}'
                             + f'/processed/{file}/',
                             "--p_target_partition_column": 'as_of_date_hr',
                             "--p_target_schema_pointer":
                             f's3://invh-sdlf-{environment}-us-east-1-'
                             + f'{account_id}-artifactory/schema-files/'
                             + f'{dataset}_schema.json',
                             "--p_transformed_database":
                             f'invh_sdlf_{environment}'
                             + '_dataengg_transformed_db',
                             "--p_transformed_output_bucket":
                             'aws-datalake-transformed-'
                             + f'{environment}-us-east-1-{account_id}-invh',
                             "--p_transformed_output_prefix":
                             f'structured/dataengg/{dataset}/',
                             "--p_transformed_table": dataset
                             },
                dag=dag
            )
    a.append(sdlf_glue_job_task_mls_transformed)

    if len(a) > 0:
        start_upload_files >> a >> end_upload_files
    else:
        start_upload_files >> end_upload_files
