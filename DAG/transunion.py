from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from custom.common.batch import new_batch
from airflow.models import Variable
import traceback
import airflow.utils.dates
import datetime
import boto3
import logging
import json
import pytz

# Default arguments for DAG
default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

# DAG definition
dag = DAG(
    'transunion_dag',
    schedule_interval='@daily',
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert,
    # manual overrides
    params={
        "start_window": None,
        "end_window": None
    }
)

# Dummy operators for start and end
start = DummyOperator(task_id='Begin', dag=dag)
end = DummyOperator(task_id='Stop', dag=dag)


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

    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'TRANSUNION'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'

    return env_var


# Function to set up Snowflake connection
def set_connection_to_snowflake():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur, sf_secret['env']


# Error handling function
def handle_error(context):
    env = Variable.get("env")
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.error(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.error(exception)
    try:
        error_json_object = json.dumps(
            ''.join(
                traceback.format_exception(
                    etype=type(exception),
                    value=exception, tb=exception.__traceback__)).strip())
        logging.error(error_json_object)
        file_name = (
            f"transunion/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.error(f"Error while handling task failure: {err}")
        raise err


def start_batch(dataset, **kwargs):
    snowflake_cur, env = set_connection_to_snowflake()

    source = f"TRANSUNION_{dataset}"
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, source)
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()

    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]

    logging.info(f"Start date: {start_date}")
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.datetime.now(LATZ)

    batch = new_batch(source, start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key=source, value=batch.get('batch_id'))


# Modified to support date ranges
def copy_cmd(**kwargs):
    ti = kwargs['ti']
    batch_id = ti.xcom_pull(
        key='TRANSUNION_data',
        task_ids='start_transunion_batch'
    )

    cursor, env = set_connection_to_snowflake()
    s = snowflake_audit()
    task_id = 'transunion_snowflake_task'
    sf_secret = get_snowflake_info(boto3.client('ssm', region_name='us-east-1'))

    s.start_audit(cursor, 'TRANSUNION',
                  sf_secret['schema'], dag.dag_id, task_id)

    etl_run_date = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')

    # --- handle manual vs scheduled run ---
    start_window = kwargs['params'].get('start_window')
    end_window = kwargs['params'].get('end_window')

    # Displayed in Airflow UI upon manual DAG trigger.
    if start_window and end_window:
        # Manual run: loop through date range
        start_dt = datetime.datetime.strptime(start_window, "%Y-%m-%d")
        end_dt = datetime.datetime.strptime(end_window, "%Y-%m-%d")
        date_list = [(start_dt + datetime.timedelta(days=x)).strftime("%Y-%m-%d")
                     for x in range((end_dt - start_dt).days + 1)]
    else:
        # Scheduled daily run
        date_list = [kwargs['ds']]

    results = []
    # Pattern is used to load files dated with the current date from S3 into snowflake
    for load_date in date_list:
        logging.info(f"Loading data for date: {load_date}")

        copy_transunion_data = f"""
            COPY INTO {sf_secret['database']}.{sf_secret['schema']}.TRANSUNION
            FROM (
                SELECT
                    SPLIT_PART(METADATA$FILENAME, '/', -1) AS FILENAME,
                    $1 AS RECORD,
                    '{batch_id}' AS BATCH_ID,
                    '{etl_run_date}' AS ETL_INSERTED_TIMESTAMP
                FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_IH_TRANSUNION_DNA/{load_date}
            )
            FILE_FORMAT = ( FORMAT_NAME = '{sf_secret['database']}.{sf_secret['schema']}.TRANSUNION_FILE_FORMAT')
        """

        cursor.execute(copy_transunion_data)
        res = cursor.fetchall()
        results.extend(res)

    s.end_success_audit(results)
    cursor.close()


# Tasks
start_transunion_batch = PythonOperator(
    task_id='start_transunion_batch',
    python_callable=start_batch,
    op_kwargs={'dataset': 'data'},
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)

copy_cmd_task = PythonOperator(
    task_id='execute_copy_command',
    python_callable=copy_cmd,
    on_failure_callback=handle_error,
    provide_context=True,
    retries=1,
    retry_delay=datetime.timedelta(minutes=2),
    dag=dag
)

# Workflow: start -> batch -> copy -> end
start >> start_transunion_batch >> copy_cmd_task >> end
