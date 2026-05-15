from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from datetime import timedelta
import pytz


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'mls_zipcodes_data_import',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=700),
    on_failure_callback=email_alert
    )

# Initializing audit class
s = snowflake_audit()


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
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
    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'MLS'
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
              'snowflake_role': 'sysadmin'
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


def create_table():
    logging.info('Create dump table')
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'create_table_snowflake_task'
    s.start_audit(cursor, 'mls_zipcodes_data_import',
                  sf_secret['schema'], dag.dag_id, task_id)
    # Creates the dump table if it doesn't exist
    create_query = ("create table if not exists " +
                    sf_secret['database']+"."+sf_secret['schema'] +
                    ".ZONE_POSTALCODES ( POSTALCODE NUMBER(38,0) NOT NULL, "
                    + " MARKETPLACE_ZONE VARCHAR(100));")
    cursor.execute(create_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


def load_data_to_snowflake():
    logging.info('Starting copy query to copy data from S3 to dump snowflake')
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'zipcode_snowflake_task'
    s.start_audit(cursor, 'mls_zipcodes_data_import',
                  sf_secret['schema'], dag.dag_id, task_id)
    tz = pytz.timezone('America/Chicago')
    logging.info('TimeStamp:')
    logging.info(tz)
    copy_query = ("copy into "+sf_secret['database']+"."+sf_secret['schema']
                  + ".ZONE_POSTALCODES from (select "
                  + "* from @" + sf_secret['database']+"."
                  + sf_secret['schema'] + ".STG_MLS_ZIPCODES)"
                  + " FILE_FORMAT = ( FORMAT_NAME =  "+sf_secret['database']
                  + "." + sf_secret['schema']
                  + ".MLS_ZIPCODES_FILE_FORMAT);")
    cursor.execute(copy_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')
secret = get_snowflake_info(client)
env = secret['env']

# Create the table if it doesn't exist
create_table_snowflake_task = PythonOperator(
        task_id='create_table_snowflake_task',
        python_callable=create_table,
        dag=dag, on_failure_callback=email_alert
    )

# Copies the Data
zipcode_snowflake_task = PythonOperator(
        task_id='zipcode_snowflake_task',
        python_callable=load_data_to_snowflake,
        dag=dag, on_failure_callback=email_alert
    )


(create_table_snowflake_task >> zipcode_snowflake_task)
