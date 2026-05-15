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
    'retries': 0
}

dag = DAG(
    'qualtrics-workflow-dataload',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=700),
    on_failure_callback=email_alert
)


def get_distribution_snowflake_info(ssm_client):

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


def load_distribution_data_to_snowflake():
    s = snowflake_audit()
    logging.info('Starting copy distribution data from S3 to snowflake')
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_distribution_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'distribution_snowflake_task'
    s.start_audit(cursor, 'QUALTRICS_DISTRIBUTION',
                  sf_secret['schema'], dag.dag_id, task_id)

    cursor.execute("DELETE FROM " + sf_secret['database'] +
                   "." + sf_secret['schema'] + ".QUALTRICS_DISTRIBUTION_DUMP;"
                   )
    cursor.execute("copy into "+sf_secret['database'] +
                   "." + sf_secret['schema'] +
                   ".QUALTRICS_DISTRIBUTION_DUMP from" +
                   "(select *,REGEXP_SUBSTR($1:surveyLink::varchar,'SV_([A-Za-z0-9]+)')," +
                   " $1:distributionId::VARCHAR, " +
                   " $1:contactLookupId::varchar " +
                   "from @"+sf_secret['database'] +
                   "." + sf_secret['schema'] +
                   ".STG_QUALTRICS_DISTRIBUTION_DNA) " +
                   "FILE_FORMAT = (FORMAT_NAME =  "+sf_secret['database'] +
                   "."+sf_secret['schema'] +
                   ".QUALTRICS_JSON);")
    cursor.execute(
        "merge into "+sf_secret['database'] +
        "." + sf_secret['schema'] +
        ".QUALTRICS_DISTRIBUTION t using " +
        " (SELECT DISTINCT * FROM " + sf_secret['database'] +
        "." + sf_secret['schema'] +
        ".QUALTRICS_DISTRIBUTION_DUMP ) s on " +
        "t.DISTRIBUTION_ID = s.DISTRIBUTION_ID " +
        "AND t.CONTACT_LOOKUP_ID = s.CONTACT_LOOKUP_ID " +
        "AND t.record:contactId = s.record:contactId "
        "when not matched then insert (RECORD, SURVEY_ID, DISTRIBUTION_ID, " +
        "CONTACT_LOOKUP_ID , INSERT_TIMESTAMP , UPDATE_TIMESTAMP ) " +
        "VALUES (S.record,S.SURVEY_ID,S.DISTRIBUTION_ID,S.CONTACT_LOOKUP_ID," +
        "convert_timezone('UTC', current_timestamp())::DATETIME , " +
        "convert_timezone('UTC', current_timestamp())::DATETIME ) " +
        "when matched then update set t.record = s.record, " +
        "t.SURVEY_ID = s.SURVEY_ID, " +
        "UPDATE_TIMESTAMP = " +
        "convert_timezone('UTC', current_timestamp())::DATETIME ;"
    )
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


def get_glue_job_name():
    job_name = f'datalake-qualtrics-distribution-dataload-{Variable.get("env")}-invh'
    return job_name


distribution_glue_job_task = GlueJobOperator(
    task_id='distribution_glue_job_task',
    job_name=get_glue_job_name(),
    script_args={
        "--TASK_ID": 'distribution_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert
)

distribution_snowflake_task = PythonOperator(
    task_id='distribution_snowflake_task',
    python_callable=load_distribution_data_to_snowflake,
    dag=dag, on_failure_callback=email_alert
)


distribution_glue_job_task >> distribution_snowflake_task
