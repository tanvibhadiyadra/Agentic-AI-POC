from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from datetime import timedelta


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 10,  # Number of retry attempts
    'retry_delay': timedelta(minutes=2),  # Delay between retry attempts
    'retry_exponential_backoff': True,  # Use exponential backoff
    'retry_on_exception': True,  # Retry on any exception
    'retry_on_failure': True,  # Retry on any non-success status
    'retry_on_timeout': True
}

dag = DAG(
    'sms-qualtrics-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='30 0 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=700),
    on_failure_callback=email_alert
)


def get_snowflake_info():

    logging.info('Getting env info')
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')

    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')

    snf_acc_param = ssm_client.get_parameter(
        Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    snf_user_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')

    snf_key_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'QUALTRICS'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


def load_sms_distribution_data_to_snowflake():
    logging.info('Starting copy sms distribution data from S3 to snowflake')
    # initializing audit class
    s = snowflake_audit()
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'distribution_snowflake_task'
    s.start_audit(cursor, 'QUALTRICS_SMS_DISTRIBUTION',
                  sf_secret['schema'], dag.dag_id, task_id)
    cursor.execute("copy into "+sf_secret['database'] +
                   "."+sf_secret['schema'] +
                   ".QUALTRICS_SMS_DISTRIBUTION from" +
                   "(select *,$1:survey_ID::varchar, " +
                   "$1:distributionId::VARCHAR " +
                   "from @"+sf_secret['database'] +
                   "."+sf_secret['schema'] +
                   ".STG_SMS_DISTRIBUTION_DNA) " +
                   "FILE_FORMAT = (FORMAT_NAME =  "+sf_secret['database'] +
                   "."+sf_secret['schema'] +
                   ".QUALTRICS_JSON);")
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


sms_distribution_glue_job_task = GlueJobOperator(
    task_id='sms_distribution_glue_job_task',
    job_name="datalake-sms-qualtrics-distribution-"+get_snowflake_info()['env']+"-invh",
    script_args={
        "--TASK_ID": 'sms_distribution_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert
)

distribution_snowflake_task = PythonOperator(
    task_id='distribution_snowflake_task',
    python_callable=load_sms_distribution_data_to_snowflake,
    dag=dag, on_failure_callback=email_alert
)


sms_distribution_glue_job_task >> distribution_snowflake_task
