from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from datetime import timedelta
from custom.common.email_alert import email_alert
import boto3
import logging

# Default DAG arguments
default_args = {'owner': 'data-and-analytics',
                'depends_on_past': False,
                'start_date': airflow.utils.dates.days_ago(1),
                'provide_context': True,
                'retries': 2,
                'email': 'enterprisedatatechnology@invitationhomes.com',
                'email_on_failure': True}

# DAG Definition
dag = DAG('syndication_history_workflow',
          default_args=default_args,
          catchup=False,
          schedule_interval='0 1 * * *',
          max_active_runs=1,
          dagrun_timeout=timedelta(minutes=20),
          on_failure_callback=email_alert)


# Fetch parameter from AWS SSM
def get_parameter(param_name):
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
    response = ssm_client.get_parameter(
        Name=param_name, WithDecryption=True
    )
    value = response.get('Parameter').get('Value')
    return value


# Build Snowflake connection info from environment and secrets
def get_syndication_history_snowflake_info():
    logging.info('Getting env info')
    env_value = get_parameter('env')
    snf_acc_value = get_parameter('/users/snowflake/account')
    snf_user_value = get_parameter('/users/snowflake/account/user')
    snf_key_value = get_parameter('/users/snowflake/account/password')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'SYNDICATION_HISTORY'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


# Initialize Snowflake Cursor with secrets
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


# Load data to Snowflake with merge
def load_syndication_history_to_snowflake():
    s = snowflake_audit()
    logging.info('Loading Syndication History daily')
    task_id = 'syndication_history_task'
    sf_secret = get_syndication_history_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)

    try:
        s.start_audit(cursor, 'PROPERTIES',
                      sf_secret['schema'], dag.dag_id, task_id)

        query = """
                merge into {db}.{sch}.PROPERTIES a
                using
                    (SELECT
                    $1:property_code::varchar AS property_code,
                    CURRENT_DATE AS feed_date,
                    $1 AS record
                    from @{db}.{sch}.STG_PROPERTIES_DNA
                    (file_format => SYNDICATION_HISTORY_JSON)
                    ) b
                        ON a.property_code = b.property_code
                        AND a.feed_date=b.feed_date
                when not matched then insert (property_code,feed_date,record)
                    values (property_code,feed_date,record)
                when matched then update set a.record = b.record;
                """.format(db=sf_secret['database'], sch=sf_secret['schema'])
        cursor.execute(query)

        res = cursor.fetchall()
        s.end_success_audit(res)
        cursor.close()

    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# Glue Job Operator Task
syndication_history_glue_job_task = GlueJobOperator(
    task_id='syndication_history_glue_job_task',
    job_name='datalake-syndication-history-{}-invh'.format(get_syndication_history_snowflake_info()['env']),
    script_args={
        "--TASK_ID": 'syndication_history_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert
)

# Python Operator Task to load Snowflake data
syndication_history_snowflake_task = PythonOperator(
    task_id='syndication_history_snowflake_task',
    python_callable=load_syndication_history_to_snowflake,
    dag=dag, on_failure_callback=email_alert
)

syndication_history_glue_job_task >> syndication_history_snowflake_task
