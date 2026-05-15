from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
import snowflake.connector
from datetime import timedelta
from custom.common.email_alert import email_alert

default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 3,
}

dag = DAG(
    'chatmeter_reviews_ingestion',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)

snf_schema = 'CHATMETER'
snf_role = 'SYSADMIN'
s3 = boto3.resource('s3')
session = boto3.session.Session()
ssm_client = session.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env = env_param.get('Parameter').get('Value')
bucket = 'snowflake-datalake-' + env + '-invh'
ec2_client = boto3.client('ec2', region_name='us-east-1')
file_format = env + '_RZ.SMS_ASSIST.SMS_ASSIST_DATA_FORMAT'
# get the snowflake authentication information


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
    env_var['schema'] = snf_schema
    env_var['role'] = snf_role

    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
        env_var['database_rz'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
        env_var['database_rz'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_TZ'
        env_var['database_rz'] = 'DEV_RZ'
    return env_var


session = boto3.session.Session()
file_check = 1
client = session.client('ssm', region_name='us-east-1')
sf_secret = get_snowflake_info(client)
params = {'snowflake_user': sf_secret['snf_user'],
          'password': sf_secret['snf_key'],
          'account': sf_secret['snf_account'],
          'warehouse': sf_secret['warehouse'],
          'database': sf_secret['database'],
          'schema': sf_secret['schema'],
          'snowflake_role': sf_secret['role']
          }

snowflake_conn = snowflake.connector.connect(
    user=sf_secret['snf_user'],
    password=sf_secret['snf_key'],
    account=sf_secret['snf_account'],
    warehouse=sf_secret['warehouse'],
    database=sf_secret['database'],
    schema=sf_secret['schema'],
    role=sf_secret['role']
)

cursor = snowflake_conn.cursor()
tableName = 'CHATMETER_REVIEWS'
market_listings_tableName = 'CHATMETER_MARKET_LISTINGS'


def load_chatmeter_reviews_to_snowflake():
    s = snowflake_audit()
    logging.info('Starting copy from S3 to snowflake')
    try:
        print("Start ETL Job")
        cur = SnowflakeCursor(params)
        # Start Audit
        s.start_audit(cur, 'chatmeter_reviews', snf_schema,
                      dag.dag_id, 'load_chatmeter_reviews_to_snowflake')
        # truncate the stage tables
        truncate_query = "truncate table " + env + \
                         "_RZ.CHATMETER.CHATMETER_REVIEWS;"
        cur.execute(truncate_query)
        # copy the data into table from stage
        copy_query = 'COPY INTO ' + env + \
                     '_RZ.CHATMETER.CHATMETER_REVIEWS FROM  @' \
                     + env + '_RZ.CHATMETER.CHATMETER_STG/chatmeter_reviews.csv \
                FILE_FORMAT = \
                    ( FORMAT_NAME = ' + file_format + ') ;'
        cur.execute(copy_query)
        res = cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise err


def load_chatmeter_market_listings_to_snowflake():
    s = snowflake_audit()
    logging.info('Starting copy of chatmeter market_listings from S3 to snowflake')
    try:
        print("Start ETL Job")
        cur = SnowflakeCursor(params)
        # Start Audit
        s.start_audit(cur, 'chatmeter_market_listings', snf_schema,
                      dag.dag_id, 'load_chatmeter_market_listings_to_snowflake')
        # truncate the stage tables
        truncate_query = "truncate table " + env + \
                         "_RZ.CHATMETER.CHATMETER_MARKET_LISTINGS;"
        cur.execute(truncate_query)
        # copy the data into table from stage
        copy_query = 'COPY INTO ' + env + \
                     '_RZ.CHATMETER.CHATMETER_MARKET_LISTINGS FROM  @' \
                     + env + '_RZ.CHATMETER.CHATMETER_STG/chatmeter_market_listings.csv \
                FILE_FORMAT = \
                    ( FORMAT_NAME = ' + file_format + ') ;'
        cur.execute(copy_query)
        res = cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise err


# Glue Job details


glue_job_name = "datalake-chatmeter-ingestion-" + env + "-invh"
market_listings_glue_job = "datalake-chatmeter-market-listings-ingestion-" + env + "-invh"

chatmeter_glue_job = GlueJobOperator(
    task_id='chatmeter_glue_job',
    job_name=glue_job_name,
    script_args={
        "--TASK_ID": 'chatmeter_glue_job',
        "--DAG_ID": dag.dag_id
    },
    dag=dag,
    on_failure_callback=email_alert
)

chatmeter_market_listings_glue_job = GlueJobOperator(
    task_id='chatmeter_market_listings_glue_job',
    job_name=market_listings_glue_job,
    script_args={
        "--TASK_ID": 'chatmeter_market_listings_glue_job',
        "--DAG_ID": dag.dag_id
    },
    dag=dag,
    on_failure_callback=email_alert
)

load_chatmeter_to_snowflake = PythonOperator(
    task_id='load_chatmeter_to_snowflake',
    python_callable=load_chatmeter_reviews_to_snowflake,
    dag=dag,
    on_failure_callback=email_alert
)

load_chatmeter_market_listings_to_snowflake = PythonOperator(
    task_id='load_chatmeter_market_listings_to_snowflake',
    python_callable=load_chatmeter_market_listings_to_snowflake,
    dag=dag,
    on_failure_callback=email_alert
)

start_load = DummyOperator(
    task_id='start_load',
    dag=dag,
    on_failure_callback=email_alert
)


start_load >> chatmeter_glue_job >> load_chatmeter_to_snowflake >> chatmeter_market_listings_glue_job >> load_chatmeter_market_listings_to_snowflake
