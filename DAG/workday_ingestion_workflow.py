from datetime import datetime, timedelta
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.email_alert import email_alert
from custom.common.batch import new_batch
from airflow.models import Variable
from airflow import DAG
import traceback
import logging
import boto3
import json
import pendulum

# setting the default arguments
default_args = {
    "owner": "data-and-analytics",
    "provide_context": True,
    "depends_on_past": False,
    "start_date": pendulum.now("America/Chicago").subtract(days=1),
    "retries": 1
}

# creating the DAG
dag = DAG(
    "workday_ingestion_workflow",
    schedule_interval='0 6 * * *',
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert
)


# function to connect to snowflake
def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


# function to get information about snowflake client
def get_snowflake_info():
    try:
        logging.info('Getting env info and snowflake variables')
        ssm_client = aws_utility.create_client('ssm')
        env_value = Variable.get("env")

        ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
        account = ssm_params.get('/users/snowflake/account')
        user = ssm_params.get('/users/snowflake/account/user')

        env_var = {'env': env_value, 'snf_account': account, 'snf_user': user}

        if (env_value == 'prod'):
            env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
        else:
            env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
        env_var['schema'] = 'WORKDAY'
        env_var['database'] = f'{env_value}_RZ'.upper()

        return env_var
    except Exception as e:
        logging.error(f"Error in connecting to Snowflake: {e}")


# function to set batch id
def set_batch_id(**kwargs):
    batch = new_batch('Workday', Variable.get("workday_from_date"),
                      (datetime.now() - timedelta(hours=8))
                      .strftime("%Y-%m-%dT%H:%M:%S"), 1)
    kwargs['ti'].xcom_push(key='workday_batch', value=batch.get('batch_id'))


# function for handling error
def handle_error(context):
    env = Variable.get('env')

    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.error(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.error(exception)
    try:
        error_json_object = json.dumps(
            ''.join(
                traceback.format_exception(
                    type(exception),
                    value=exception, tb=exception.__traceback__)).strip())
        logging.error(error_json_object)
        file_name = (
            f"Workday/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)

        # storing error into s3
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.error(f"Error while handling task failure: {err}")
        raise err


# function to copy data into snowflake
def copy_data_into_snowflake(**kwargs):
    s = snowflake_audit()
    ti = kwargs['ti']

    batch_id = ti.xcom_pull(key='workday_batch',
                            task_ids="workday_setting_batch_id")

    # setting connection to snowflake
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)

    task_id = 'workday_copy_command_task'
    s.start_audit(cursor, 'WORKERS', sf_secret['schema'], dag.dag_id, task_id)

    run_date = datetime.now().strftime('%Y-%m-%d')
    etl_run_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')

    # truncating the RZ table
    cursor.execute(f"TRUNCATE TABLE {sf_secret['database']}.{sf_secret['schema']}.WORKERS")

    # copy command
    workday_workers = f"""
    COPY INTO {sf_secret['database']}.{sf_secret['schema']}.WORKERS
    FROM (
        SELECT
                '{batch_id}' AS batch_id,
                $1 as records,
                '{etl_run_date}' as insert_timestamp,
        FROM @{
        sf_secret['database']}.{sf_secret['schema']}.stg_workday/workers/run_date={run_date}/
    )
    FILE_FORMAT = (
        FORMAT_NAME =
            '{sf_secret['database']}.{sf_secret['schema']}.XML_WORKDAY') """

    cursor.execute(workday_workers)
    res = cursor.fetchall()
    s.end_success_audit(res)

    cursor.close()


# dag tasks
copy_cmd_task = PythonOperator(
    task_id="copy_data_to_snowflake",
    python_callable=copy_data_into_snowflake,
    dag=dag,
    on_failure_callback=handle_error
)

set_batch_id_task = PythonOperator(
    task_id="workday_setting_batch_id",
    python_callable=set_batch_id,
    dag=dag,
    on_failure_callback=handle_error
)

glue_job_task = GlueJobOperator(
    task_id="executing_glue_job",
    job_name=f"workday-data-ingestion-{Variable.get('env')}-invh",
    dag=dag,
    script_args={
        "--CONFIG_FILE_PATH": (
            f"datalake-jobs-code-{Variable.get('env')}-us-east-1-"
            f"{Variable.get('account_id')}-invh/dna-datalake-"
            "glue/workday/config.json"),
        "--DAG_ID": dag.dag_id,
        "--TASK_ID": "executing_glue_job"
    },
    on_failure_callback=handle_error
)

dbt_task = DBTOperator(
    task_id='dbt_trigger_job',
    job_name=f"workday-job-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select tag:workday --vars '{"workday_workers_batch_id": "{{ ti.xcom_pull(key="workday_batch")}}"}' '''
    ],
    dag=dag,
    timeout=5400,
    check_interval=120,
    on_failure_callback=handle_error
)

# dummy operator tasks
start_task = DummyOperator(
    task_id='start_task',
    dag=dag
)

end_task = DummyOperator(
    task_id='end_task',
    dag=dag
)

# task dependecies
start_task >> set_batch_id_task >> glue_job_task
glue_job_task >> copy_cmd_task >> dbt_task >> end_task
