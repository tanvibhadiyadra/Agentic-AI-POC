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
from airflow.models import Variable


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 2
}

dag = DAG(
    'qualtrics-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=700),
    on_failure_callback=email_alert
)


def get_contacts_snowflake_info(ssm_client):

    logging.info('Getting env info')
    env_value = Variable.get("env")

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


def load_contacts_data_to_snowflake():
    # initializing audit class
    s = snowflake_audit()
    logging.info('Load contacts data to snowflake')
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_contacts_snowflake_info(client)
    env = sf_secret['env']
    print(env)
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'contacts_snowflake_task'
    cursor.execute("TRUNCATE TABLE " +
                   sf_secret['database'] +
                   "."+sf_secret['schema']+".QUALTRICS_CONTACTS")
    s.start_audit(cursor, 'QUALTRICS_CONTACTS',
                  sf_secret['schema'], dag.dag_id, task_id)
    cursor.execute("copy into "+sf_secret['database']+"." +
                   sf_secret['schema'] +
                   ".QUALTRICS_CONTACTS(contactId,email,json_data)" +
                   "from (select $1:contactId::varchar,$1:email::varchar," +
                   "* from @" +
                   sf_secret['database']+"."+sf_secret['schema'] +
                   ".STG_QUALTRICS_CONTACTS_DNA)" +
                   "file_format = (format_name = "+sf_secret['database'] +
                   "."+sf_secret['schema']+".QUALTRICS_CONTACTS_JSON);")
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


def get_contacts_glue_job_name():
    contacts_glue_job_name = f'datalake-qualtrics-contacts-{Variable.get("env")}-invh'
    return contacts_glue_job_name


contacts_glue_job_task = GlueJobOperator(
    task_id='contacts_glue_job_task',
    job_name=get_contacts_glue_job_name(),
    script_args={
        "--TASK_ID": 'contacts_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert
)

contacts_snowflake_task = PythonOperator(
    task_id='contacts_snowflake_task',
    python_callable=load_contacts_data_to_snowflake,
    dag=dag, on_failure_callback=email_alert
)


contacts_glue_job_task >> contacts_snowflake_task
