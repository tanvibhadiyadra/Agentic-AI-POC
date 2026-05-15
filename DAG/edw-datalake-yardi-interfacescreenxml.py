import logging
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert, email_on_success
import pendulum
from custom.common.snowflake_audit import snowflake_audit
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator


def get_env_and_schedule():
    # using airflow varibale for getting the environment to thr Airflow
    env_value = Variable.get('env')
    # Determine schedule based on environment value
    schedule = '30 08 * * *' if env_value == 'prod' else '33 05 * * *'
    return env_value, schedule


# Get environment and schedule
env, schedule = get_env_and_schedule()


def get_snowflake_cursor():
    # Initialize the SSM client for AWS Systems Manager
    ssm_client = aws_utility.create_client('ssm')

    # Parameters to retrieve from SSM
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    # Snowflake configuration based on the environment
    if env.upper() in ["DEV", "QA"]:
        snf_warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        snf_warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'
    snf_role = f"SVC_{env.upper()}_ETL_ROLE"
    database_name = f"{env.upper()}_RZ"

    # Establish connection to Snowflake
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': snf_warehouse,
              'database': database_name,
              'schema': 'YARDI_STAGING',
              'snowflake_role': snf_role
              }
    cursor = SnowflakeCursor(params)

    # Create and return the cursor
    return cursor, database_name


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 1,
}

dag = DAG(
    'edw-datalake-yardi-interfacescreenxml',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=1,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


def update_date(table_requested):
    logging.info('Updating date in audit')
    cursor, database_name = get_snowflake_cursor()
    s = snowflake_audit()
    logging.info('Merging into Target table')

    tables_check = ["TRANSRCHARGE", "GLDETAIL6M", "GLDETAILHACCT", "TRANSDAILYRCHARGE", "TRANSPAYMENTTYPE"]

    try:
        if table_requested in tables_check:
            s.start_audit(cursor, table_requested, 'YARDI_STAGING', dag.dag_id, 'INSERT_data')
            query = f"CALL {database_name}.YARDI_STAGING.SP_{table_requested}_INSERT()"
            cursor.execute(query)
        elif table_requested in ("DETAIL", "GLDETAIL"):
            cursor.execute(f"SELECT JOB_FROM FROM {database_name}.YARDI_STAGING.GLUE_DATE_PARAMS WHERE JOB_TABLE='{table_requested}'")
            JOB_FROM = cursor.fetchone()[0]
            logging.info(JOB_FROM)

            cursor.execute(f"SELECT JOB_TO FROM {database_name}.YARDI_STAGING.GLUE_DATE_PARAMS WHERE JOB_TABLE='{table_requested}'")
            JOB_TO = cursor.fetchone()[0]
            logging.info(JOB_TO)

            query = f"CALL {database_name}.YARDI_STAGING.SP_{table_requested}_MERGE('{JOB_FROM}', '{JOB_TO}')"
            cursor.execute(query)
        elif table_requested in ("INTERFACESCREENXML"):
            query = f"CALL {database_name}.YARDI_STAGING.SP_{table_requested}_MERGE()"
            cursor.execute(query)
        else:
            query = f"CALL {database_name}.YARDI_STAGING.SP_{table_requested}_MERGE()"
            cursor.execute(query)

        logging.info('Updating data params')
        if table_requested != "INTERFACESCREENXML":
            cursor.execute(f"CALL {database_name}.YARDI_STAGING.SP_UPDATE_JOB_PARAMS('{table_requested}')")
    except Exception as e:
        logging.error(f"An error occurred while executing the query: {str(e)}")
        raise e


def load_interfacescreenxml_table(**kwargs):
    cursor, database_name = get_snowflake_cursor()

    truncate_query = f"truncate table {database_name}.YARDI_STAGING.STG_interfacescreenxml"
    cursor.execute(truncate_query)

    try:
        # Glue Job Operator
        run_glue_job = GlueJobOperator(
            task_id='load_interfacescreenxml_table',
            job_name=f'edw-datalake-yardi-interfacescreenxml-{env}-invh',
            script_args={'--DAG_ID': kwargs['dag'].dag_id, '--TASK_ID': 'interfacescreenxml_table'},
            region_name='us-east-1'
        )

        run_glue_job.execute(context=kwargs)
    except Exception as e:
        # Log the error with details
        logging.error(f"An error occurred during the Glue job execution: {str(e)}")
        raise e

    update_date('INTERFACESCREENXML')
    logging.info('INTERFACESCREENXML table loaded')


load_interfacescreenxml_table = PythonOperator(
    task_id='load_interfacescreenxml_table',
    python_callable=load_interfacescreenxml_table,
    dag=dag
)

start_load = DummyOperator(task_id='start_load', dag=dag)
end_load = DummyOperator(task_id='end_load', dag=dag)

start_load >> load_interfacescreenxml_table >> end_load
