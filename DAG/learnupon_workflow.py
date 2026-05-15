from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from datetime import date, timedelta, datetime, timezone
from airflow.models import Variable
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.batch import new_batch
import pytz
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
import json
import traceback


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 2
}

dag = DAG(
    'learnupon',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert
)


current_date = datetime.now(timezone.utc).date()

run_date = date.today().strftime('%Y-%m-%d')
folder_name_full_load = f'run_date={run_date}'

last_updated_date = "watermark date"
folder_name_incremental = f'Data_Updated_After={last_updated_date}'


def handle_error(context):
    env = Variable.get("env")
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.info(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    try:
        error_json_object = json.dumps(''.join(traceback.format_exception(
            etype=type(exception), value=exception, tb=exception.__traceback__)).strip())
        logging.info(error_json_object)
        file_name = f"learnupon/errors/error_date={execution_date}/{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json"
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object('datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.error(err)

        raise err


# get snowflake connection related info from param store


def get_snowflake_info():
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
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
    env_var['schema'] = 'LEARNUPON'
    env_var['audit_schema'] = 'PUBLIC'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
        env_var['database_audit'] = 'QA_AUDIT'
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
        env_var['database_audit'] = 'PROD_AUDIT'
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['database'] = 'DEV_RZ'
        env_var['database_audit'] = 'DEV_AUDIT'
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    return env_var


# set snowflake connection
def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'database_audit': sf_secret['database_audit'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur

# retriew last dag run date


def data_transferred_after():
    logging.info('get previous load date')
    sf_secret = get_snowflake_info()
    env = sf_secret['env']
    logging.info(env)
    snf_schema = 'PUBLIC'
    if env.lower() == 'dev':
        snf_database = 'DEV_AUDIT'
    if env.lower() == 'qa':
        snf_database = 'QA_AUDIT'
    if env.lower() == 'prod':
        snf_database = 'PROD_AUDIT'
    cursor = set_connection_to_snowflake(sf_secret)
    query = f""" select watermark_value from {snf_database}.{snf_schema}.WATERMARK_TABLE
        where JOB_NAME = 'learnupon-daily-load' and  WATERMARK_LABEL = 'Enrollments_Last_LoadDate' ;"""
    cursor.execute(query)
    results = cursor.fetchall()
    logging.info(results)
    logging.info(type(results))
    previous_load_date = results[0][0]
    logging.info(previous_load_date)
    # previous_load_date = "2023-06-06"
    logging.info(previous_load_date)
    logging.info(current_date)
    return previous_load_date

# load users data to RZ  and TZ feom s3


def load_users_data_to_snowflake(**kwargs):
    s = snowflake_audit()
    task_instance = kwargs['task_instance']
    learnupon_batch_id = task_instance.xcom_pull(key='LearnUpon')
    logging.info('Load users data to snowflake')
    sf_secret = get_snowflake_info()
    env = sf_secret['env']
    logging.info(env)
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'users_snowflake_task'
    s.start_audit(cursor, 'LEARNUPON_USERS',
                  sf_secret['schema'], dag.dag_id, task_id)
    cursor.execute("select count(*) from "+sf_secret['database']+"." +
                   sf_secret['schema'] +
                   ".USERS")
    count0 = cursor.fetchall()
    logging.info(count0)

    users_query = f"""
        COPY INTO {sf_secret['database']}.{sf_secret['schema']}.USERS(JSON_DATA, batch_id)
        FROM (
            SELECT * , '{learnupon_batch_id}' AS batch_id
            FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_DA_LEARNUPON_DATA/users/{folder_name_full_load}/
        )
        FILE_FORMAT = (FORMAT_NAME = {sf_secret['database']}.{sf_secret['schema']}.LEARNUPON);"""
    logging.info(users_query)
    cursor.execute(users_query)

    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()

#  we dont need learning_path now, keeping the code for future application requirements
# load learning_paths data to RZ  and TZ feom s3  S3->RZ->RCZ->TZ
# def load_learning_paths_data_to_snowflake(**kwargs):
#     task_instance = kwargs['task_instance']
#     learnupon_batch_id = task_instance.xcom_pull(key='LearnUpon')
#     logging.info('Load learning_paths data to snowflake')
#     session = boto3.session.Session()
#     client = session.client('ssm', region_name='us-east-1')
#     sf_secret = get_snowflake_info(client)
#     env = sf_secret['env']
#     logging.info(env)
#     cursor = set_connection_to_snowflake(sf_secret)
#     task_id = 'learning_paths_snowflake_task'

#     s.start_audit(cursor, 'LEARNUPON',
#                   sf_secret['schema'], dag.dag_id, task_id)
#     cursor.execute("select count(*) from "+sf_secret['database']+"." +
#                    sf_secret['schema'] +
#                    ".LEARNING_PATH")
#     count0 = cursor.fetchall()
#     logging.info(count0)

#     learning_paths_query = f"""
#         COPY INTO {sf_secret['database']}.{sf_secret['schema']}.LEARNING_PATH(JSON_DATA, batch_id)
#         FROM (
#             SELECT * , '{learnupon_batch_id}' AS batch_id
#             FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_DA_LEARNUPON_DATA/learning_paths/{folder_name_full_load}/
#         )
#         FILE_FORMAT = (FORMAT_NAME = {sf_secret['database']}.{sf_secret['schema']}.LEARNUPON);"""
#     logging.info(learning_paths_query)
#     cursor.execute(learning_paths_query)

#     res = cursor.fetchall()
#     s.end_success_audit(res)
#     cursor.close()


# load courses data to RZ  and TZ feom s3
def load_courses_data_to_snowflake(**kwargs):
    s = snowflake_audit()
    task_instance = kwargs['task_instance']
    learnupon_batch_id = task_instance.xcom_pull(key='LearnUpon')
    logging.info('Starting copy learnupon courses data from S3 to snowflake')
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'courses_snowflake_task'
    s.start_audit(cursor, 'LEARNUPON', sf_secret['schema'], dag.dag_id, task_id)

    cursor.execute("select count(*) from "+sf_secret['database']+"." +
                   sf_secret['schema'] +
                   ".COURSES")
    courses_query = f"""
        COPY INTO {sf_secret['database']}.{sf_secret['schema']}.COURSES(JSON_DATA, batch_id)
        FROM (
            SELECT * , '{learnupon_batch_id}' AS batch_id
            FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_DA_LEARNUPON_DATA/courses/{folder_name_full_load}/
        )
        FILE_FORMAT = (FORMAT_NAME = {sf_secret['database']}.{sf_secret['schema']}.LEARNUPON);"""
    logging.info(courses_query)
    cursor.execute(courses_query)

    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# load enrollments data to RZ  and TZ from s3
def load_enrollments_data_to_snowflake(param_load_type, **kwargs):
    s = snowflake_audit()
    task_instance = kwargs['task_instance']
    learnupon_batch_id = task_instance.xcom_pull(key='LearnUpon')
    logging.info('Load enrollments data to snowflake')
    sf_secret = get_snowflake_info()
    env = sf_secret['env']
    logging.info(env)
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'enrollments_snowflake_task'
    s.start_audit(cursor, 'LEARNUPON_ENROLLMENTS',
                  sf_secret['schema'], dag.dag_id, task_id)

    logging.info("param_load_type: " + param_load_type)

    prev_load_date = data_transferred_after()
    folder_name_incremental = f'data_updated_after={prev_load_date}'
    logging.info(folder_name_incremental)

    if param_load_type == "FULL":

        enrollments_query = f"""
            COPY INTO {sf_secret['database']}.{sf_secret['schema']}.ENROLLMENTS(JSON_DATA, batch_id)
            FROM (
                SELECT * , '{learnupon_batch_id}' AS batch_id
                FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_DA_LEARNUPON_DATA/enrollments/{folder_name_full_load}/
            )
            FILE_FORMAT = (FORMAT_NAME = {sf_secret['database']}.{sf_secret['schema']}.LEARNUPON);"""
        logging.info(enrollments_query)
        cursor.execute(enrollments_query)

    else:

        enrollments_query = f"""
            COPY INTO {sf_secret['database']}.{sf_secret['schema']}.ENROLLMENTS(JSON_DATA, batch_id)
            FROM (
                SELECT * , '{learnupon_batch_id}' AS batch_id
                FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_DA_LEARNUPON_DATA/enrollments/{folder_name_incremental}/
            )
            FILE_FORMAT = (FORMAT_NAME = {sf_secret['database']}.{sf_secret['schema']}.LEARNUPON);"""
        logging.info(enrollments_query)
        logging.info(enrollments_query)
        cursor.execute(enrollments_query)

    res = cursor.fetchall()
    logging.info(res)
    s.end_success_audit(res)
    cursor.close()

#  we dont need Learning_path_enrollments now, keeping the code for future application requirements
# load learning_path_enrollments data to RZ  and TZ from s3
# def load_learning_path_enrollments_data_to_snowflake(param_load_type, **kwargs):
#     task_instance = kwargs['task_instance']
#     learnupon_batch_id = task_instance.xcom_pull(key='LearnUpon')
#     logging.info('Load learning_path_enrollments data to snowflake')
#     session = boto3.session.Session()
#     client = session.client('ssm', region_name='us-east-1')
#     sf_secret = get_snowflake_info(client)
#     env = sf_secret['env']
#     logging.info(env)
#     cursor = set_connection_to_snowflake(sf_secret)
#     task_id = 'learning_path_enrollments_snowflake_task'
#     s.start_audit(cursor, 'LEARNUPON_LEARNING_PATH_ENROLLMENTS',
#                   sf_secret['schema'], dag.dag_id, task_id)

#     logging.info("param_load_type: " + param_load_type)

#     prev_load_date = data_transferred_after()
#     folder_name_incremental = f'data_updated_after={prev_load_date}'

#     if param_load_type == "FULL":

#         learning_path_enrollments_query = f"""
#             COPY INTO {sf_secret['database']}.{sf_secret['schema']}.LEARNING_PATH_ENROLLMENTS(JSON_DATA, batch_id)
#             FROM (
#                 SELECT * , '{learnupon_batch_id}' AS batch_id
#                 FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_DA_LEARNUPON_DATA/learning_path_enrollments/{folder_name_full_load}/
#             )
#              PATTERN='.*learning_path_enrollments_hist.*.json'
#             FILE_FORMAT = (FORMAT_NAME = {sf_secret['database']}.{sf_secret['schema']}.LEARNUPON);"""
#         logging.info(learning_path_enrollments_query)
#         cursor.execute(learning_path_enrollments_query)

#     else:

#         learning_path_enrollments_query = f"""
#             COPY INTO {sf_secret['database']}.{sf_secret['schema']}.LEARNING_PATH_ENROLLMENTS(JSON_DATA, batch_id)
#             FROM (
#                 SELECT * , '{learnupon_batch_id}' AS batch_id
#                 FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_DA_LEARNUPON_DATA/learning_path_enrollments/{folder_name_incremental}/
#             )
#              PATTERN='.*learning_path_enrollments_daily.*.json'
#             FILE_FORMAT = (FORMAT_NAME = {sf_secret['database']}.{sf_secret['schema']}.LEARNUPON);"""
#         logging.info(learning_path_enrollments_query)
#         cursor.execute(learning_path_enrollments_query)

#     res = cursor.fetchall()
#     s.end_success_audit(res)
#     cursor.close()


def start_batch(**kwargs):
    LATZ = pytz.timezone('America/Los_Angeles')
    datetime_la = datetime.now(LATZ)
    batch = new_batch('LearnUpon', datetime_la, datetime_la, 1)
    kwargs['ti'].xcom_push(key='LearnUpon', value=batch.get('batch_id'))


def update_watermark_table():
    logging.info('upate the watermark table')
    sf_secret = get_snowflake_info()
    env = sf_secret['env']
    logging.info(env)
    cursor = set_connection_to_snowflake(sf_secret)
    jobname = 'learnupon-daily-load'
    watermark_label = 'Enrollments_Last_LoadDate'
    update_query = (
        "UPDATE " +
        sf_secret['database_audit'] +
        "."+sf_secret['audit_schema']+".WATERMARK_TABLE set " +
        "WATERMARK_VALUE='" +
        current_date.strftime('%Y-%m-%d') +
        "',INSERT_DATETIME= convert_timezone('UTC', current_timestamp())" +
        "::DATETIME " +
        " where Job_Name = '" + jobname + "'and WATERMARK_LABEL = '" +
        watermark_label + "';"
    )
    cursor.execute(update_query)

    res = cursor.fetchall()
    logging.info(res)
    cursor.close()


# Glue Job details
# env = Variable.get("env")
glue_job_name = "learnupon-modular"
load_type = Variable.get("learnupon_load_type")

# glue job tasks based on metrics
users_glue_job_task = GlueJobOperator(
    task_id='users_glue_job_task',
    job_name=glue_job_name,
    script_args={
        "--TASK_ID": 'users_glue_job_task',
        "--DAG_ID": dag.dag_id,
        "--metric": "users",
        "--load_type": load_type
    },
    dag=dag, on_failure_callback=handle_error
)

# learning_paths_glue_job_task = GlueJobOperator(
#     task_id='learning_paths_glue_job_task',
#     job_name=glue_job_name,
#     script_args={
#         "--TASK_ID": 'learning_paths_glue_job_task',
#         "--DAG_ID": dag.dag_id,
#         "--metric": "learning_paths",
#         "--load_type": load_type
#     },
#     dag=dag, on_failure_callback=handle_error
# )

courses_glue_job_task = GlueJobOperator(
    task_id='courses_glue_job_task',
    job_name=glue_job_name,
    script_args={
        "--TASK_ID": 'courses_glue_job_task',
        "--DAG_ID": dag.dag_id,
        "--metric": "courses",
        "--load_type": load_type
    },
    dag=dag, on_failure_callback=handle_error
)
enrollments_glue_job_task = GlueJobOperator(
    task_id='enrollments_glue_job_task',
    job_name=glue_job_name,
    script_args={
        "--TASK_ID": 'enrollments_glue_job_task',
        "--DAG_ID": dag.dag_id,
        "--metric": "enrollments",
        "--load_type": load_type
    },
    dag=dag, on_failure_callback=handle_error
)

# learning_path_enrollments_glue_job_task = GlueJobOperator(
#     task_id='learning_path_enrollments_glue_job_task',
#     job_name=glue_job_name,
#     script_args={
#         "--TASK_ID": 'learning_path_enrollments_glue_job_task',
#         "--DAG_ID": dag.dag_id,
#         "--metric": "learning_path_enrollments",
#         "--load_type": load_type
#     },
#     dag=dag, on_failure_callback=handle_error
# )

# snowflake tasks
users_snowflake_task = PythonOperator(
    task_id='users_snowflake_task',
    python_callable=load_users_data_to_snowflake,
    dag=dag, provide_context=True, on_failure_callback=handle_error
)

courses_snowflake_task = PythonOperator(
    task_id='courses_snowflake_task',
    python_callable=load_courses_data_to_snowflake,
    dag=dag, provide_context=True, on_failure_callback=handle_error
)

enrollments_snowflake_task = PythonOperator(
    task_id='enrollments_snowflake_task',
    python_callable=load_enrollments_data_to_snowflake,
    op_kwargs={"param_load_type": load_type},
    dag=dag, provide_context=True, on_failure_callback=handle_error
)

# learning_paths_snowflake_task = PythonOperator(
#     task_id='learning_paths_snowflake_task',
#     python_callable=load_learning_paths_data_to_snowflake,
#     dag=dag, provide_context=True, on_failure_callback=handle_error
# )

# learning_path_enrollments_snowflake_task = PythonOperator(
#     task_id='learning_path_enrollments_snowflake_task',
#     python_callable=load_learning_path_enrollments_data_to_snowflake,
#     op_kwargs={"param_load_type": load_type},
#     dag=dag, provide_context=True, on_failure_callback=handle_error
# )


start_learnupon_batch = PythonOperator(
    task_id='start_learnupon_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'response'},
    provide_context=True, on_failure_callback=handle_error, dag=dag
)

watermark_update_task = PythonOperator(
    task_id='watermark_update',
    python_callable=update_watermark_table,
    dag=dag, provide_context=True, on_failure_callback=handle_error
)

start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)


dbt_task = DBTOperator(
    task_id='dbt_trigger_job',
    job_name=f"learnupon-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select 'rcz_users' --vars '{"users_batch_id": "{{ ti.xcom_pull(key="LearnUpon")}}"}' ''',
        '''dbt run --select 'rcz_courses' --vars '{"courses_batch_id": "{{ ti.xcom_pull(key="LearnUpon")}}"}' ''',
        '''dbt run --select 'rcz_enrollments' --vars '{"enrollments_batch_id": "{{ ti.xcom_pull(key="LearnUpon")}}"}' ''',
        '''dbt run --select 'tz_users' --vars '{"users_batch_id": "{{ ti.xcom_pull(key="LearnUpon")}}"}' ''',
        '''dbt run --select 'tz_courses' --vars '{"courses_batch_id": "{{ ti.xcom_pull(key="LearnUpon")}}"}' ''',
        '''dbt run --select 'tz_enrollments' --vars '{"enrollments_batch_id": "{{ ti.xcom_pull(key="LearnUpon")}}"}' '''],
    dag=dag, timeout=5400, check_interval=120)


run_cz_learnupon_workflow = TriggerDagRunOperator(
    task_id="cz_learnupon_workflow",
    trigger_dag_id="cz-learnupon-workflow",
    conf={
        "learnupon_batch_id": "{{ti.xcom_pull(key='LearnUpon')}}"
    },
    dag=dag,
)


start >> start_learnupon_batch
start_learnupon_batch >> users_glue_job_task
users_glue_job_task >> users_snowflake_task
users_snowflake_task >> courses_glue_job_task
courses_glue_job_task >> courses_snowflake_task
courses_snowflake_task >> enrollments_glue_job_task
enrollments_glue_job_task >> enrollments_snowflake_task
enrollments_snowflake_task >> dbt_task
dbt_task >> watermark_update_task >> run_cz_learnupon_workflow >> end
