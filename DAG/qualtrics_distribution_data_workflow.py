from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.etl_job import _ETL_JOB
from custom.common.snowflake_utility import *
import boto3
import logging
from airflow.models import Variable


default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'email': 'praveen.vaddimgunta@invitationhomes.com',
    'email_on_failure': True
}

dag = DAG(
    'Qualtrics-distribution-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily'
)


def get_snowflake_info(ssm_client):

    logging.info('Getting env info')
    env_value = Variable.get("env")

    snf_acc_param = ssm_client.get_parameter(Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    snf_user_param = ssm_client.get_parameter(Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')

    snf_key_param = ssm_client.get_parameter(Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user': snf_user_value, 'snf_key': snf_key_value}
    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'QUALTRICS'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'
    return env_var


def load_data_to_snowflake():
    logging.info('Starting copy from S3 to snowflake')
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': 'sysadmin'
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    task_id = 'python_snowflake_task'
    sql1 = "copy into "+sf_secret['database']+"."+sf_secret['schema']+".QUALTRICS_DISTRIBUTION_DATA from (select * from @"+sf_secret['database']+"."+sf_secret['schema']+".STG_QUALTRICS_DISTRIBUITON_DATA) FILE_FORMAT = ( FORMAT_NAME =  "+sf_secret['database']+"."+sf_secret['schema']+".QUALTRICS_DISTRIBUTION_FILE_FORMAT);"
    job = _ETL_JOB(snowflake_cur, 'QUALTRICS_DISTRIBUTION_DATA', sf_secret['schema'], 'Qualtrics-distribution-workflow', sql1, env, task_id)
    job._etl_job()
    snowflake_cur.close()


# session = boto3.session.Session()
# client = session.client('ssm', region_name='us-east-1')
# secret = get_snowflake_info(client)
# env = secret['env']
# bucket_name = 'datalake-etl-glue-dev-invh'
# glue_job_name = f"datalake-qualtrics-distribution-{env}-invh"
# glue_iam_role = 'datalake-glue-access-role'
# script_location = f"s3://lambda-functions-{env}-invh/dna-datalake-glue/qualtrics-distribution/"
# logging.info(script_location)

glue_job_task = GlueJobOperator(
    task_id='glue_job_task',
    job_name=f"datalake-qualtrics-distribution-{Variable.get('env')}-invh",
    script_location=f"s3://lambda-functions-{Variable.get('env')}-invh/dna-datalake-glue/qualtrics-distribution/",
    iam_role_name='datalake-glue-access-role',
    script_args=None,
    dag=dag
)

python_snowflake_task = PythonOperator(
    task_id='python_snowflake_task',
    python_callable=load_data_to_snowflake,
    dag=dag
)

glue_job_task >> python_snowflake_task
