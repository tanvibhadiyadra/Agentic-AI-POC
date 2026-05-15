from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import BranchPythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.batch import new_batch
from airflow.models import Variable
import traceback
import airflow.utils.dates
import datetime
import time
import boto3
import logging
import json

# Default arguments for DAG
default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

# DAG definition
dag = DAG(
    'Google_analytics_workflow',
    schedule_interval='0 0 * * *',
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert
)

# initializing audit class


# Function to get Snowflake connection info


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
    env_var['schema'] = 'GOOGLE_ANALYTICS'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'

    return env_var


# Function to set up Snowflake connection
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
            f"google-analytics/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.error(f"Error while handling task failure: {err}")
        raise err


def copy_cmd(**kwargs):
    ti = kwargs['ti']
    # Retrieve the batch ID set in a previous task
    batch_id = ti.xcom_pull(key='GoogleAnalytics',
                            task_ids='start_google_analytics_batch')

    # Set up a Snowflake connection
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    s = snowflake_audit()
    task_id = 'ga_snowflake_task'
    s.start_audit(cursor, 'EVENTS',
                  sf_secret['schema'], dag.dag_id, task_id)

    run_date = datetime.datetime.now().strftime('%Y-%m-%d')
    etl_run_date = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')
    # Snowflake COPY command to load data from S3 to Snowflake
    copy_google_analytics_events = f""" COPY INTO {sf_secret['database']}.{sf_secret['schema']}.EVENTS
                                        FROM (
                                            SELECT
                                                '{batch_id}' AS batch_id,
                                                '{etl_run_date}' as etl_date,
                                                $1
                                            FROM @{sf_secret['database']}.{sf_secret['schema']}.google_analytics_stage/run_date={run_date}/
                                        )
                                        FILE_FORMAT = ( FORMAT_NAME = '{sf_secret['database']}.{sf_secret['schema']}.GOOGLE_ANALYTICS_JSON') """

    cursor.execute(copy_google_analytics_events)

    res = cursor.fetchall()
    s.end_success_audit(res)

    cursor.close()


def alert_task():
    # Establish a connection to Snowflake
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)

    query = F""" SELECT COUNT(DISTINCT WATERMARK_DATE)
                FROM {sf_secret['database']}.{sf_secret['schema']}.WATERMARK
                WHERE STATUS != 'SUCCESS'  """

    cursor.execute(query)
    try:
        result = cursor.fetchall()
        total_unsuccessed_task = int(result[0][0])

        if total_unsuccessed_task != 0:
            raise ValueError("Dates in watermark table are not successful")

    except Exception as e:
        logging.error("Error fetching data:", e)
    finally:
        if cursor:
            cursor.close()


def start_batch(**kwargs):
    # Retrieve the 'watermark_dates' variable as a dictionary
    dates_dict = Variable.get('watermark_dates', deserialize_json=True)
    if not dates_dict:
        raise ValueError("No dates found in Variable.")

    # Extract and convert dates from the dictionary values
    dates = [datetime.datetime.strptime(date_str, '%Y-%m-%d') for date_str in dates_dict.values()]

    # Calculate the start and end dates for the batch
    start_date = min(dates)
    end_date = max(dates)

    # Create a new batch and push the batch ID to XCom
    batch = new_batch('GoogleAnalytics', start_date, end_date, 1)
    kwargs['ti'].xcom_push(key='GoogleAnalytics', value=batch.get('batch_id'))


def watermark_Update_event_date():

    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    s = snowflake_audit()
    task_id = 'ga_snowflake_task'
    s.start_audit(cursor, 'EVENTS',
                  sf_secret['schema'], dag.dag_id, task_id)

    dates_dict = Variable.get('watermark_dates', deserialize_json=True)
    if not dates_dict:
        raise ValueError("No dates found in Variable.")

    # Extract and convert the date values from the dictionary
    dates = [datetime.datetime.strptime(date_str, '%Y-%m-%d') for date_str in dates_dict.values()]

    for event_date in dates:
        event_date_str = event_date.strftime('%Y-%m-%d')
        update_watermark_status = f"""  UPDATE {sf_secret['database']}.{sf_secret['schema']}.WATERMARK
                                        SET STATUS = 'SUCCESS'
                                        WHERE WATERMARK_DATE = TO_DATE('{event_date_str}') """
        cursor.execute(update_watermark_status)
        res = cursor.fetchall()
        s.end_success_audit(res)

    cursor.close()


def insert_dates(**kwargs):
    # Establish a connection to Snowflake using the AWS SSM client
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)

    run_date = datetime.datetime.now().strftime('%Y-%m-%d')

    for i in range(1, 5):
        watermark_date = (datetime.datetime.now() -
                          datetime.timedelta(days=i)).strftime('%Y-%m-%d')

        sql = f""" INSERT INTO {sf_secret['database']}.{sf_secret['schema']}.WATERMARK (STATUS, RUN_DATE, WATERMARK_DATE)
                   VALUES ('Not Started', '{run_date}', '{watermark_date}');"""

        cursor.execute(sql)

    cursor.execute(f""" SELECT DISTINCT WATERMARK_DATE
                       FROM {sf_secret['database']}.{sf_secret['schema']}.WATERMARK
                       WHERE STATUS != 'SUCCESS' """)

    # make date in str format by which we can use in brach_opertor for path determination
    dates = [row[0].strftime('%Y-%m-%d') for row in cursor.fetchall()]
    date_mapping = {f"D-{i+1}": date for i, date in enumerate(dates)}

    # Set the variable as a dictionary
    Variable.set('watermark_dates', json.dumps(date_mapping))

    cursor.close()


def wait_function():
    time.sleep(180)


def get_unprocessed_dates(**kwargs):
    # Retrieve the 'watermark_dates' variable as a dictionary
    dates_dict = Variable.get('watermark_dates', deserialize_json=True)

    if not dates_dict:
        raise ValueError("No dates found in Variable.")

    return dates_dict


def decide_which_path(**kwargs):
    # Get unprocessed dates as a dictionary
    unprocessed_dates = get_unprocessed_dates(**kwargs)

    if not unprocessed_dates:
        return 'end_dag'

    valid_task_ids = [f"execute_glue_job_for_{day_key}" for day_key in unprocessed_dates.keys()]

    return valid_task_ids


start_google_analytics_batch = PythonOperator(
    task_id='start_google_analytics_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'response'},
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)

insert_dates_task = PythonOperator(
    task_id='insert_dates_to_watermark',
    python_callable=insert_dates,
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)


branch_task = BranchPythonOperator(
    task_id='decide_next_steps',
    python_callable=decide_which_path,
    on_failure_callback=handle_error,
    dag=dag
)

wait_task = PythonOperator(
    task_id='wait_for_branch_processing_completion',
    provide_context=True,
    python_callable=wait_function,
    on_failure_callback=handle_error,
    dag=dag
)

email_alert_task = PythonOperator(
    task_id='email_alert_task',
    provide_context=True,
    python_callable=alert_task,
    on_failure_callback=handle_error,
    trigger_rule="all_success",
    dag=dag
)

watermark_Update = PythonOperator(
    task_id='watermark_Update',
    provide_context=True,
    python_callable=watermark_Update_event_date,
    on_failure_callback=handle_error,
    trigger_rule="all_success",
    dag=dag
)

copy_cmd_task = PythonOperator(
    task_id='execute_copy_command',
    python_callable=copy_cmd,
    on_failure_callback=handle_error,
    provide_context=True,
    retries=1,
    retry_delay=datetime.timedelta(minutes=2),
    trigger_rule="all_success",
    dag=dag
)


dbt_task = DBTOperator(
    task_id='dbt_trigger_job',
    job_name=f"google_analytics-{Variable.get('env')}-invh",
    steps_override=[
        '''
        dbt run --select tag:google_analytics --vars '{"google_analytics_batch_id": "{{ ti.xcom_pull(key="GoogleAnalytics")}}"}'
        '''],
    dag=dag,
    trigger_rule="all_success",
    timeout=15000,
    check_interval=120)

end_dag = DummyOperator(
    task_id='end_dag',
    dag=dag
)

run_cz_google_analytics_workflow = TriggerDagRunOperator(
    task_id="cz_google_analytics_workflow",
    trigger_dag_id="cz-google-analytics-workflow",
    conf={
        "batch_id": "{{ti.xcom_pull(key='GoogleAnalytics')}}"
    },
    dag=dag,
    trigger_rule="all_success",
)

# Task dependencies
insert_dates_task >> wait_task >> start_google_analytics_batch >> branch_task >> copy_cmd_task >> watermark_Update >> email_alert_task >> dbt_task >> run_cz_google_analytics_workflow >> end_dag

# Scheduling tasks for each unprocessed date
for day_key, event_date_string in get_unprocessed_dates().items():
    # Define a GlueJobOperator and copy command task for each unprocessed date
    glue_job_task = GlueJobOperator(
        task_id=f"execute_glue_job_for_{day_key}",
        job_name=f"google-analytics-ingestion-{Variable.get('env')}-invh",
        on_failure_callback=handle_error,
        script_args={
            "--DAG_ID": dag.dag_id,
            "--TASK_ID": f"execute_glue_job_for_{day_key}",
            "--EVENT_DATE": event_date_string  # Use the date string directly
        },
        dag=dag
    )

    # Task dependencies
    branch_task >> glue_job_task >> copy_cmd_task >> watermark_Update >> end_dag
