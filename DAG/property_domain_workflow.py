from datetime import datetime
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from custom.common.email_alert import email_alert
from custom.common.batch import new_batch
from airflow.utils.dates import days_ago
from airflow.models import Variable
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
from airflow.models import DagRun
from airflow.utils.session import provide_session
import traceback
import logging
import boto3
import json
import pytz
from custom.common.aws_utility import aws_utility

# setting the default arguments
default_args = {
    "owner": "data-and-analytics",
    "provide_context": True,
    "depends_on_past": False,
    "start_date": days_ago(1),
    "retries": 1
}

# creating the DAG
dag = DAG(
    "property_domain_workflow",
    schedule_interval=None,
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert
)


# function to connect to snowflake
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


# function to get information about snowflake client
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')
    logging.info('Getting env info')
    env_value = Variable.get('env')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    # snf_acc_param = ssm_client.get_parameter(
    #     Name='/users/snowflake/account', WithDecryption=True)
    # snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    # snf_user_param = ssm_client.get_parameter(
    #     Name='/users/snowflake/account/user', WithDecryption=True)
    # snf_user_value = snf_user_param.get('Parameter').get('Value')

    # snf_key_param = ssm_client.get_parameter(
    #     Name='/users/snowflake/account/password', WithDecryption=True)
    # snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value,
               "snf_account": ssm_params.get('/users/snowflake/account'),
               "snf_user": ssm_params.get('/users/snowflake/account/user'),
               "snf_key": ssm_params.get('/users/snowflake/account/password')}

    # setting enviroment variable
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'MAINSTAY'
    env_var['database'] = f'{env_value}_RZ'.upper()

    return env_var


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    env = sf_secret['env']

    source_name = "MAINSTAY_MS_ID"
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, source_name)
    cursor.execute(get_batch_sql)
    batch_info = cursor.fetchall()

    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]

    logging.info(f"Start date: {start_date}")
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)

    batch = new_batch(source_name, start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key=source_name, value=batch.get('batch_id'))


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
            f"mainstay/errors/error_date={execution_date}/"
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

    batch_id = ti.xcom_pull(key='MAINSTAY_MS_ID')

    # setting connection to snowflake
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)

    task_id = 'mainstay_copy_command_task'
    s.start_audit(cursor, 'MAINSTAY', sf_secret['schema'], dag.dag_id, task_id)
    etl_run_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')

    # copy command
    copy_cmd_query = f"""
    COPY INTO {sf_secret['database']}.{sf_secret['schema']}.YARDI_PROPERTY_LOOKUP
    FROM (
        SELECT
                $1 as ms_id,
                $2 as yardipropertycode,
                '{batch_id}' AS batch_id,
                '{etl_run_date}' as etl_inserted_timestamp,
        FROM @{
        sf_secret['database']}.{sf_secret['schema']}.stg_mainstay/
    )
    FILE_FORMAT = (
        FORMAT_NAME =
            '{sf_secret['database']}.{sf_secret['schema']}.mainstay_csv') """

    cursor.execute(copy_cmd_query)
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

start_batch_task = PythonOperator(
    task_id='start_batch_task',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'MAINSTAY_MS_ID'},
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)

glue_job_task = GlueJobOperator(
    task_id="executing_glue_job",
    job_name="property-domain-"+Variable.get("env")+"-invh",
    dag=dag,
    script_args={
        "--DAG_ID": dag.dag_id,
        "--TASK_ID": "executing_glue_job",
        "--ENV": Variable.get("env")
    },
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

# wait_for_upstream = ExternalTaskSensor(
#     task_id='wait_for_upstream',
#     external_dag_id='ox_mainstay_workflow',
#     external_task_id=None,
#     allowed_states=['success'],
#     mode='poke',
#     poke_interval=60,
#     timeout=3600,
#     retries=3,
#     retry_delay=timedelta(minutes=5),
#     dag=dag,
#     on_failure_callback=handle_error
# )


@provide_session
def check_upstream_dag(session=None, **kwargs):
    dag_id = 'ox_mainstay_workflow'
    last_run = session.query(DagRun).filter(
        DagRun.dag_id == dag_id
    ).order_by(DagRun.execution_date.desc()).first()

    if not last_run:
        raise Exception(f"No runs found for DAG: {dag_id}")
    if last_run.get_state() != 'success':
        raise Exception(f"Last run of DAG '{dag_id}' was not successful. Status: {last_run.get_state()}")

    # All good — continue
    return True


wait_for_upstream = PythonOperator(
    task_id='wait_for_upstream',
    python_callable=check_upstream_dag,
    dag=dag,
    on_failure_callback=handle_error
)


dbt_job_task = DBTOperator(
    task_id='trigger_dbt_job',
    job_name=f"property-domain-job-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select tag:property_domain --vars '{"property_domain_batch_id": "{{ti.xcom_pull(key="MAINSTAY_MS_ID")}}"}' '''
    ],
    dag=dag,
    timeout=5400,
    check_interval=120,
    on_failure_callback=handle_error
)


start_task >> wait_for_upstream >> start_batch_task >> glue_job_task >> copy_cmd_task >> dbt_job_task >> end_task
