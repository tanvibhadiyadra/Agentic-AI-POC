from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
from datetime import datetime
import boto3

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2022, 5, 24),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    'sample-example-dbt-operator-dag',
    default_args=default_args,
    catchup=False,
)
session = boto3.session.Session()
ssm_client = session.client('ssm', region_name='us-east-1')

dbt_token_param = ssm_client.get_parameter(
    Name='/dbt/token', WithDecryption=True)
dbt_token_value = dbt_token_param.get('Parameter').get('Value')

dbt_account_param = ssm_client.get_parameter(
    Name='/dbt/account_id', WithDecryption=True)
dbt_account_value = dbt_account_param.get('Parameter').get('Value')
dbt_account_id = int(dbt_account_value)

env = ssm_client.get_parameter(Name='env', WithDecryption=True)
env_value = env.get('Parameter').get('Value')

with dag:
    hello_task = DBTOperator(task_id='dbt_test_job',
                             token=dbt_token_value, account_id=dbt_account_id,
                             job_name=f"demo-job-{env_value}-invh",
                             timeout=60, check_interval=20)
