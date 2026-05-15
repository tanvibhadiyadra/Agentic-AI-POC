from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from datetime import datetime, timedelta
from custom.common.email_alert import email_alert
from airflow.models import Variable
from custom.common.batch import new_batch
import json
import traceback
import pytz
from custom.operator.dbt.DBTOperator import DBTOperator

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'email_on_retry': False,
    'email_on_failure': True
}

dag = DAG(
    'geotab-api-trip-dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=90),
    on_failure_callback=email_alert
)


# get snowflake info:
def get_snowflake_info():

    logging.info('Getting env info')
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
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
    env_var['schema'] = 'NATIONAL_RTM'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'

    params = {'snowflake_user': env_var['snf_user'],
              'password': env_var['snf_key'],
              'account': env_var['snf_account'],
              'warehouse': env_var['warehouse'],
              'database': env_var['database'],
              'schema': env_var['schema'],
              'snowflake_role': f"svc_{env_value}_etl_role",
              'env': env_var['env']
              }

    return params


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snowflake_user'],
              'account': sf_secret['account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['snowflake_role']
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    get_batch_sql = f"CALL {env}_RZ.BATCH.GET_LAST_BATCH_INFO('Geotab Other');"
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch("Geotab Other", start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key="Geotab Other", value=batch.get('batch_id'))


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
            f"geotab-other/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


# loading data of device API from S3 to Snowflake GEOTAB_DEVICE table

def load_geotab_device_data(**kwargs):
    task_instance = kwargs['task_instance']
    batch_id = task_instance.xcom_pull(key='Geotab Other')
    params = get_snowflake_info()
    try:
        task_id = 'load_device_data_task'
        snowflake_cur = SnowflakeCursor(params)
        s = snowflake_audit()
        s.start_audit(snowflake_cur, 'GEOTAB_DEVICE', params['schema'],
                      dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + params['database'] + "." + params['schema'] +
            ".GEOTAB_DEVICE from " +
            "(select * ,CURRENT_TIMESTAMP(),$1:id::varchar," +
            f"'{batch_id}',CURRENT_TIMESTAMP() from @" +
            params['database'] + "." + params['schema'] +
            ".STG_GEOTAB_DNA/DEVICE) FILE_FORMAT = ( FORMAT_NAME =  " +
            params['database'] + "." + params['schema'] +
            ".GEOTAB_JSON_RAWDATA);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# loading data of trip API from S3 to Snowflake GEOTAB_TRIPS table
def load_geotab_trip_data(**kwargs):
    task_instance = kwargs['task_instance']
    batch_id = task_instance.xcom_pull(key='Geotab Other')
    params = get_snowflake_info()
    try:
        task_id = 'load_trip_data_task'
        snowflake_cur = SnowflakeCursor(params)
        s = snowflake_audit()
        s.start_audit(snowflake_cur, 'GEOTAB_TRIPS', params['schema'],
                      dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + params['database'] + "." + params['schema'] +
            ".GEOTAB_TRIPS from " +
            "(select * ,CURRENT_TIMESTAMP(),$1:id::varchar," +
            " $1:device.id::varchar,"
            f"'{batch_id}',CURRENT_TIMESTAMP() from @" +
            params['database'] + "." + params['schema'] +
            ".STG_GEOTAB_DNA/TRIPS) FILE_FORMAT = ( FORMAT_NAME =  " +
            params['database'] + "." + params['schema'] +
            ".GEOTAB_JSON_RAWDATA);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# loading data of exceptionEvent API from
# S3 to Snowflake GEOTAB_EXCEPTIONEVENT table
def load_geotab_exceptionEvent_data(**kwargs):
    task_instance = kwargs['task_instance']
    batch_id = task_instance.xcom_pull(key='Geotab Other')
    params = get_snowflake_info()
    try:
        task_id = 'load_exceptionEvent_data_task'
        snowflake_cur = SnowflakeCursor(params)
        s = snowflake_audit()
        s.start_audit(snowflake_cur, 'GEOTAB_EXCEPTIONEVENT',
                      params['schema'], dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + params['database'] + "." + params['schema'] +
            ".GEOTAB_EXCEPTIONEVENT from " +
            "(select * ,CURRENT_TIMESTAMP(),$1:id::varchar," +
            f"'{batch_id}',CURRENT_TIMESTAMP() from @" +
            params['database'] + "." + params['schema'] +
            ".STG_GEOTAB_DNA/ExceptionEvent) FILE_FORMAT = ( FORMAT_NAME =  " +
            params['database'] + "." + params['schema'] +
            ".GEOTAB_JSON_RAWDATA);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# Loading data of Group API from S3 to GEOTAB_GROUP table
def load_geotab_group_data(**kwargs):
    task_instance = kwargs['task_instance']
    batch_id = task_instance.xcom_pull(key='Geotab Other')
    params = get_snowflake_info()
    try:
        task_id = 'load_group_data_task'
        snowflake_cur = SnowflakeCursor(params)
        s = snowflake_audit()
        s.start_audit(snowflake_cur, 'GEOTAB_GROUP', params['schema'],
                      dag.dag_id, task_id)
        sql1 = "delete from "+params['database'] + \
            "."+params['schema']+".GEOTAB_GROUP"
        snowflake_cur.execute(sql1)
        snowflake_cur.execute(
            "copy into " + params['database'] + "." + params['schema'] +
            ".GEOTAB_GROUP from " +
            "(select * ,CURRENT_TIMESTAMP(),$1:id::varchar," +
            f"'{batch_id}',CURRENT_TIMESTAMP() from @" +
            params['database'] + "." + params['schema'] +
            ".STG_GEOTAB_DNA/GROUP) FILE_FORMAT = ( FORMAT_NAME =  " +
            params['database'] + "." + params['schema'] +
            ".GEOTAB_JSON_RAWDATA);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# Loading data of zonetype API from S3 to GEOTAB_ZONETYPE table
def load_geotab_zonetype_data(**kwargs):
    task_instance = kwargs['task_instance']
    batch_id = task_instance.xcom_pull(key='Geotab Other')
    params = get_snowflake_info()
    try:
        task_id = 'load_zonetype_data_task'
        snowflake_cur = SnowflakeCursor(params)
        s = snowflake_audit()
        s.start_audit(snowflake_cur, 'GEOTAB_ZONETYPE', params['schema'],
                      dag.dag_id, task_id)
        sql1 = "delete from "+params['database'] + \
            "."+params['schema']+".GEOTAB_ZONETYPE"
        snowflake_cur.execute(sql1)
        snowflake_cur.execute(
            "copy into " + params['database'] + "." + params['schema'] +
            ".GEOTAB_ZONETYPE from (select * ,CURRENT_TIMESTAMP()" +
            ",$1:id::varchar," +
            f"'{batch_id}',CURRENT_TIMESTAMP() from @" +
            params['database'] + "." + params['schema'] +
            ".STG_GEOTAB_DNA/ZONETYPE) FILE_FORMAT = ( FORMAT_NAME =  " +
            params['database'] + "." + params['schema'] +
            ".GEOTAB_JSON_RAWDATA);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# Loading data of Address API from S3 to GEOTAB_TRIP_ADDRESS table
def load_geotab_TripAddress_data(**kwargs):
    task_instance = kwargs['task_instance']
    batch_id = task_instance.xcom_pull(key='Geotab Other')
    params = get_snowflake_info()
    try:
        task_id = 'load_TripAddress_data_task'
        snowflake_cur = SnowflakeCursor(params)
        s = snowflake_audit()
        s.start_audit(snowflake_cur, 'GEOTAB_TRIP_ADDRESS',
                      params['schema'], dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into "+params['database']+"."+params['schema'] +
            ".GEOTAB_TRIP_ADDRESS from " +
            "(select t.$1 ,t.$2 ,t.$3 ,t.$4 , Current_TIMESTAMP()," +
            f"'{batch_id}',CURRENT_TIMESTAMP() from @" +
            params['database']+"."+params['schema'] +
            ".STG_GEOTAB_DNA/address t) FILE_FORMAT = ( FORMAT_NAME =  " +
            params['database']+"."+params['schema']+".GEOTAB_CSV);"
        )
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


start_batch_task = PythonOperator(
    task_id='start_batch_task',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'geotab_other'},
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)

# calling main raw table glue job
geotab_glue_job_task = GlueJobOperator(
    task_id='geotab_glue_job_task',
    job_name=f"datalake-geotab-api-{Variable.get('env')}-invh",
    script_args={
        "--TASK_ID": 'geotab_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert,
    retries=2,
    retry_delay=timedelta(minutes=15)
)


# Calling TripAddress Glue Job, retries added for glue job timeouts and delays
trip_address_glue_job_task = GlueJobOperator(
    task_id='trip_address_glue_job_task',
    job_name=f"datalake-geotab-trip-address-{Variable.get('env')}-invh",
    script_args={
        "--TASK_ID": 'trip_address_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert,
    retries=2,
    retry_delay=timedelta(minutes=15)
)

# All python DAG for calling above python funtion
# which used for loading data from S3 to Snowflake
# Dag used for loading Device table
load_device_data_task = PythonOperator(
    task_id='load_device_data_task',
    python_callable=load_geotab_device_data,
    dag=dag, on_failure_callback=email_alert
)

# Dag used for loading DEOTAB_TRIP table
load_trip_data_task = PythonOperator(
    task_id='load_trip_data_task',
    python_callable=load_geotab_trip_data,
    dag=dag, on_failure_callback=email_alert
)
# Dag used for loading DEOTAB_exceptionEvent table
load_exceptionEvent_data_task = PythonOperator(
    task_id='load_exceptionEvent_data_task',
    python_callable=load_geotab_exceptionEvent_data,
    dag=dag, on_failure_callback=email_alert
)

# Dag used for loading DEOTAB_GROUP table
load_group_data_task = PythonOperator(
    task_id='load_group_data_task',
    python_callable=load_geotab_group_data,
    dag=dag, on_failure_callback=email_alert
)


# Dag used for loading DEOTAB_ZONETYPE table
load_zonetype_data_task = PythonOperator(
    task_id='load_zonetype_data_task',
    python_callable=load_geotab_zonetype_data,
    dag=dag, on_failure_callback=email_alert
)

# Dag used for loading DEOTAB_TripAddress table
load_TripAddress_data_task = PythonOperator(
    task_id='load_TripAddress_data_task',
    python_callable=load_geotab_TripAddress_data,
    dag=dag, on_failure_callback=email_alert
)


run_dbt_task = DBTOperator(
    task_id='geotab_trip_dbt_job',
    job_name=f"geotab-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:geotab_other --vars '{"geotab_other_batch_id": "{{ ti.xcom_pull(key="Geotab Other")}}"}' '''
    ],
    dag=dag, on_failure_callback=email_alert
)

# DAG Calling
# first it will load data into raw table
start_batch_task >> geotab_glue_job_task
geotab_glue_job_task >> [
    load_device_data_task, load_exceptionEvent_data_task, load_group_data_task,
    load_zonetype_data_task]
# once GEOTAB_TRIP populated it will load TRIP_ADDRESS table
geotab_glue_job_task >> load_trip_data_task
load_trip_data_task >> trip_address_glue_job_task
trip_address_glue_job_task >> load_TripAddress_data_task >> run_dbt_task
