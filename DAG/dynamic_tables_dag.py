from custom.datadog.dynamic_table_datadog import LogstoDatadog
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
from custom.common.snowflake_utility import SnowflakeCursor
import airflow.utils.dates
import boto3
import pandas as pd
import logging
from datetime import timedelta, datetime
from airflow.models import Variable
from custom.common.email_alert import email_alert


default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'dynamic-tables-logs-to-datadog',
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert,
    schedule_interval='0 * * * *'
)


def get_snowflake_info(ssm_client):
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
    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'DS_UW'
    env_var['database'] = 'DEV_SZ'

    return env_var


def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': 'ANALYST'
              }
    cursor = SnowflakeCursor(params)
    return cursor


def logs_to_datadog():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    print(sf_secret)
    env = sf_secret['env']
    cursor = set_connection_to_snowflake(sf_secret)

    dates_str = Variable.get('dynamic_table_dates')
    command = f"""
        SELECT
            QUALIFIED_NAME AS table_name,
            state AS status,
            CASE
                WHEN state = 'FAILED' THEN CAST(STATE_MESSAGE AS VARCHAR(16777216))
                WHEN state = 'UPSTREAM_FAILED' THEN CAST(STATE_MESSAGE AS VARCHAR(16777216))
                WHEN state = 'SUCCEEDED' THEN CAST(STATISTICS AS VARCHAR(16777216))
                ELSE STATE_MESSAGE
            END AS message,
            '{env}' AS env,
            'snowflake-dynamic-table' AS service,
            STATISTICS AS run_statistics,
            DATABASE_NAME as database,
            SCHEMA_NAME as schema,
            DATA_TIMESTAMP as data_timestamp,
            CASE
                WHEN state = 'FAILED' THEN CAST(STATE_MESSAGE AS VARCHAR(16777216))
                WHEN state = 'UPSTREAM_FAILED' THEN CAST(STATE_MESSAGE AS VARCHAR(16777216))
                WHEN state = 'SUCCEEDED' THEN CAST(STATISTICS AS VARCHAR(16777216))
                ELSE STATE_MESSAGE
            END AS info,
            STATE_MESSAGE as state_message,
            state AS run_status,
        FROM
            TABLE(INFORMATION_SCHEMA.DYNAMIC_TABLE_REFRESH_HISTORY())
        WHERE LOWER(DATABASE_NAME) LIKE '{env}%' AND
            dateadd(HH,7,data_timestamp) >= '{dates_str}';
    """

    print(command)
    cursor.execute(command)

    column_names = [
        "table_name",
        "status",
        "message",
        "env",
        "service",
        "run_statistics",
        "database",
        "schema",
        "data_timestamp",
        "info",
        "state_message",
        "run_status"
    ]

    profiling_curs = cursor.fetchall()

    df = pd.DataFrame(profiling_curs, columns=column_names)
    print(df)
    ddsource_value = "snowflake-dynamic-table-logs"

    LogstoDatadog(df, ddsource_value)

    current_datetime = datetime.now()
    formatted_datetime = current_datetime.strftime("%Y-%m-%d %H:%M:%S")
    str_time = str(formatted_datetime)
    Variable.set('dynamic_table_dates', str_time)


start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)

logs_task = PythonOperator(
    task_id='dynamic_table_log',
    python_callable=logs_to_datadog,
    op_args=[],
    op_kwargs={},
    dag=dag,
    provide_context=True
)

start >> logs_task >> end
