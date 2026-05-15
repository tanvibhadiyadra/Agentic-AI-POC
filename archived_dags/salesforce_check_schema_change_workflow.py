from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.etl_job import _ETL_JOB
import boto3


default_args = {
'owner': 'airflow',
'depends_on_past': False,
'start_date': airflow.utils.dates.days_ago(1),
'provide_context': True,
'retries': 0,
'email': ['praveen.vaddimgunta@invitationhomes.com','naim.halai@invitationhomes.com'],
'email_on_failure': True
}

#glue job name call from dag 
session = boto3.session.Session()
ssm_client = session.client('ssm', region_name='us-east-1')   
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env = env_param.get('Parameter').get('Value')
salesforce_glue_job_name = f'datalake-salesforce-schema-change-{env}-invh'
dag = DAG(
    'salesforce-check-schema-change-workflow', 
    default_args=default_args, 
    catchup=False, 
    schedule_interval='30 */5 * * *' #calling after every 5 hours and 30 minutes
    )

salesforce_check_schema_change_workflow = GlueJobOperator(
    task_id = 'salesforce_check_schema_change_workflow',
    job_name = salesforce_glue_job_name,
    script_args=None,
    dag = dag
)

salesforce_check_schema_change_workflow

