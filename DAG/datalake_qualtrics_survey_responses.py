from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from datetime import timedelta, datetime
import pytz
from airflow.models import Variable


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'qualtrics-survey-responses',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=700),
    on_failure_callback=email_alert
)

# Initializing audit class


def get_survery_response_snowflake_info(ssm_client):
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
    # need to check if RZ or TZ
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


# def create_dump_table():
#     s = snowflake_audit()
#     logging.info('Create dump table')
#     session = boto3.session.Session()
#     client = session.client('ssm', region_name='us-east-1')
#     sf_secret = get_survery_response_snowflake_info(client)
#     cursor = set_connection_to_snowflake(sf_secret)
#     task_id = 'survey_response_snowflake_task'
#     s.start_audit(cursor, 'QUALTRICS_SURVEY_DUMP',
#                   sf_secret['schema'], dag.dag_id, task_id)
#     # Creates the dump table if it doesn't exist
#     create_query = ("create table if not exists " +
#                     sf_secret['database']+"."+sf_secret['schema'] +
#                     ".QUALTRICS_SURVEY_DUMP ( COPY_DATE DATE NOT NULL, RECORDS" +
#                     " VARIANT NOT NULL);")
#     cursor.execute(create_query)
#     res = cursor.fetchall()
#     s.end_success_audit(res)
#     cursor.close()


def load_merge_data_to_snowflake():
    s = snowflake_audit()
    logging.info('Starting copy query to copy data from S3 to dump snowflake')
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_survery_response_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'survey_response_snowflake_task'
    s.start_audit(cursor, 'QUALTRICS_SURVEY_RESPONSES',
                  sf_secret['schema'], dag.dag_id, task_id)
    tz = pytz.timezone('America/Chicago')
    # Current date to add it as copy date in the dump table to differenciate
    # the data from the previous days data
    # Current date variable is defined below
    current_date = datetime.now(tz).strftime('%Y-%m-%d')
    logging.info(current_date)
    # Copy Query
    copy_query = ("copy into "+sf_secret['database']+"."+sf_secret['schema'] +
                  ".QUALTRICS_SURVEY_DUMP from (select '" + current_date +
                  "',* from @" + sf_secret['database']+"." +
                  sf_secret['schema'] + ".STG_QUALTRICS_SURVEY_RESULTS_DATA_DNA)" +
                  " FILE_FORMAT = ( FORMAT_NAME =  "+sf_secret['database'] +
                  "." + sf_secret['schema'] +
                  ".QUALTRICS_SURVEY_RESPONSE_JSON_DATA);")
    cursor.execute(copy_query)
    logging.info('Merging survey data from dump to survey table snowflake')
    # Merge the data from the dump table to the survery responses table
    # by filter it by the copy date
    # Merge Query
    merge_query = ("merge into " + sf_secret['database']+"." +
                   sf_secret['schema'] + ".SURVEY_RESPONSES" +
                   " a using (with tdata as (select RECORDS:surveyid as " +
                   "survey_id, RECORDS:surveyname as survey_name, RECORDS:" +
                   "responseidcolumnname as response_id_column, RECORDS:reco" +
                   "rdeddatecolumnname as recorded_date_column, RECORDS as " +
                   "record from "+sf_secret['database']+"." +
                   sf_secret['schema'] +
                   ".QUALTRICS_SURVEY_DUMP where COPY_DATE = '" +
                   current_date + "') select record[tdata.response_id_" +
                   "column] as response_id, record[tdata.recorded_date_colum" +
                   "n] as recorded_date, survey_id, survey_name, record from" +
                   " tdata ) as b on a.response_id=b.response_id when not ma" +
                   "tched then insert (response_id, recorded_date,survey_id," +
                   " survey_name, create_date, update_date, record) values (" +
                   "response_id, recorded_date,survey_id, survey_name, curre" +
                   "nt_timestamp(), current_timestamp(), record) when matche" +
                   "d then update set a.record=b.record, a.recorded_date=b.r" +
                   "ecorded_date,a.update_date=current_timestamp();")
    cursor.execute(merge_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


def get_glue_job_name():
    env = Variable.get("env")
    job_name = (f'datalake-qualtrics-survey-responses-{env}-invh')
    return job_name


# Runs the Glue Job
survey_response_glue_job_task = GlueJobOperator(
    task_id='survey_response_glue_job_task',
    job_name=get_glue_job_name(),
    script_args={
        "--TASK_ID": 'survey_response_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag
)

# # Create the Dump table if it doesn't exist
# create_table_snowflake_task = PythonOperator(
#     task_id='create_table_snowflake_task',
#     python_callable=create_dump_table,
#     dag=dag, on_failure_callback=email_alert
# )

# Copies and Merges the Data
survey_response_snowflake_task = PythonOperator(
    task_id='survey_response_snowflake_task',
    python_callable=load_merge_data_to_snowflake,
    dag=dag, on_failure_callback=email_alert
)


(survey_response_glue_job_task >> survey_response_snowflake_task)
