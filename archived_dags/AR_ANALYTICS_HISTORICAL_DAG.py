from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
import airflow.utils.dates
from datetime import datetime
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from datetime import timedelta
from custom.common.email_alert import email_alert

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'schedule_interval': '@once',
    'retries': 0
}

# Initializing DAG
dag = DAG(
    'ar_analytics_historial',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)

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
    env_var['schema'] = 'TABLEAU_OUTPUT_CONSOLIDATION'
    env_var['stage'] = 'STG_TABLEAU_OUTPUT'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'
    return env_var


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

env_var = sf_secret['env']

todaysdate = datetime.now().strftime("%Y-%m-%d")


# Copy data from s3 to  AR_ANALYTICS_HISTORICAL table
def copy_to_ar_analytics_db():
    s = snowflake_audit()
    try:
        task_id = 'copy_to_ar_analytics_db_table_task'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'AR_ANALYTICS_HISTORICAL',
                      sf_secret['schema'],
                      dag.dag_id, task_id)
        sql1 = ("truncate table " + sf_secret['database'] + "." +
                sf_secret['schema'] + ".AR_ANALYTICS_HISTORICAL;")

        sql2 = (
            "COPY INTO " + sf_secret['database'] + "." + sf_secret['schema'] +
            "." + "AR_ANALYTICS_HISTORICAL" +
            " FROM @STG_TABLEAU_OUTPUT/performing_occupancy" +
            "/combined_AR_analytics.csv"

        )

        snowflake_cur.execute(sql1)
        snowflake_cur.execute(sql2)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


ar_analytics_glue_name = "datalake-ar-analytics-historical-"+env_var+"-invh"

ar_analytics_glue_job_task = GlueJobOperator(
    task_id='ar_analytics_glue_job_task',
    job_name=ar_analytics_glue_name,
    script_args={
        "--TASK_ID": 'ar_analytics_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag,
    on_failure_callback=email_alert
)


copy_to_AR_Analytics_db_table_task = PythonOperator(
    task_id='copy_to_ar_analytics_db_table_task',
    python_callable=copy_to_ar_analytics_db,
    dag=dag,
    on_failure_callback=email_alert
)

ar_analytics_glue_job_task >> copy_to_AR_Analytics_db_table_task
