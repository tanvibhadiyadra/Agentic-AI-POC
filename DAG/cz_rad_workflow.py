from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from datetime import timedelta, datetime
from custom.common.batch import new_batch
import traceback
import json
from airflow.models import Variable
import pytz
from custom.common.aws_utility import aws_utility
import pendulum
from airflow.sensors.python import PythonSensor
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import DagRun
from airflow.utils.state import State
from airflow.utils.session import provide_session

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    # 'start_date': datetime(2024, 1, 1),
    'start_date': pendulum.datetime(2024, 1, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 2
}


dag = DAG(
    'cz-rad-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 7 * * *',  # Daily at 7 AM CST/CDT
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=240),
    on_failure_callback=email_alert,
    params={
        'rad': '''{
            "load_type": "Incremental"
        }'''}  # Load Type can be Full Load also
)


# Fetch Snowflake credentials from parameter store
def get_snowflake_info():
    logging.info('Getting env info')
    ssm_client = aws_utility.create_client('ssm')

    env_value = Variable.get("env")
    snowflake_ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    snf_acc_value = snowflake_ssm_params.get('/users/snowflake/account')
    snf_user_value = snowflake_ssm_params.get('/users/snowflake/account/user')

    env_var = {'env': env_value,
               'snf_account': snf_acc_value,
               'snf_user': snf_user_value,
               'role': f"svc_{env_value}_etl_role"}
    # env_var['warehouse'] = 'AWS_WH'
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'BATCH'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


# custom error callback function to log errors in S3
def handle_error(context):
    env = Variable.get("env")
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.info(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    try:
        error_json_object = json.dumps(
            ''.join(
                traceback.format_exception(
                    type(exception),
                    value=exception, tb=exception.__traceback__)).strip())
        logging.info(error_json_object)
        file_name = (
            f"RAD/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


# Start the rad batch and get batch_id
def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, 'RAD_CZ')
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch('RAD_CZ', start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key='RAD_CZ', value=batch.get('batch_id'))

    # Get DAG Params
    dag_params = kwargs['dag_run'].conf.get('rad')
    load_type = 'Incremental'
    if dag_params is not None:
        dag_params = json.loads(dag_params)
        load_type = dag_params.get('load_type')
    kwargs['ti'].xcom_push(key='load_type', value=load_type)


# check if edw load has been completed or not
def check_edw_status():
    env = Variable.get("env")
    query = f"SELECT COUNT(*) AS COUNT FROM {env}_TZ.EDW.SNF_EDW_LOAD_STATUS WHERE CAST(INSERTDATETIME AS DATE) = CURRENT_DATE() AND STATUS = 'COMPLETED'"
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    snowflake_cur = SnowflakeCursor(params)
    snowflake_cur.execute(query)
    response = snowflake_cur.fetch_single_element()
    logging.info(f"Returned Response is {response}")
    if response == 1:
        return True
    return False


# check for latest successful dag run of edw_propertytenanthistory DAG
def has_latest_dag_run_succeeded():
    dag_id_to_check = 'edw-adhoc-propertytenanthistory'

    @provide_session
    def _get_latest_run(session=None):
        latest_run = session.query(DagRun).filter(
            DagRun.dag_id == dag_id_to_check
        ).order_by(DagRun.execution_date.desc()).first()

        if latest_run is None:
            logging.info(f"[Sensor] No DAG run found for DAG ID: {dag_id_to_check}")
            return False

        logging.info(f"[Sensor] Found {dag_id_to_check} run:")
        logging.info(f"         Run ID         : {latest_run.run_id}")
        logging.info(f"         Execution Date : {latest_run.execution_date}")
        logging.info(f"         State          : {latest_run.state}")
        logging.info(f"         Run Type       : {latest_run.run_type}")
        logging.info(f"         Externally Triggered: {latest_run.external_trigger}")

        # Only succeed if the latest run was successful
        return latest_run.state == State.SUCCESS

    return _get_latest_run()


start_rad_batch = PythonOperator(
    task_id='start_rad_cz_batch',
    python_callable=start_batch,
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)

check_edw_status_sensor_task = PythonSensor(
    task_id='check_edw_status',
    python_callable=check_edw_status,
    poke_interval=300,
    timeout=60 * 60 * 3,
    mode='poke',
    on_failure_callback=handle_error,
    dag=dag
)

run_dbt_task = DBTOperator(
    task_id='rad_cz_dbt_job',
    job_name=f"rad-cz-job-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select cz_rad_audit_check --vars '{"rad_batch_id": "{{ ti.xcom_pull(key="RAD_CZ")}}", "load_type": "{{ ti.xcom_pull(key="load_type")}}"}' '''
    ],
    on_failure_callback=handle_error,
    dag=dag
)

wait_for_latest_successful_dag_run = PythonSensor(
    task_id='wait_for_latest_successful_propertytenanthistory_dag_run',
    python_callable=has_latest_dag_run_succeeded,
    mode='poke',
    poke_interval=300,
    timeout=60 * 60 * 3,
    on_failure_callback=handle_error,
    dag=dag
)
# Run sensors in parallel
# [check_edw_status_sensor_task, wait_for_latest_successful_dag_run] >> start_rad_batch >> run_dbt_task
start_rad_batch >> run_dbt_task
