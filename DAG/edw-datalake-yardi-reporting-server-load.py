import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert
import time
from custom.common.email_alert import email_on_success
import pendulum
from datetime import timedelta
from datetime import datetime
from botocore.exceptions import ClientError
import concurrent.futures
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.exceptions import AirflowException
from datetime import datetime as dt
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,  # Global retry configuration for the entire DAG
    'retry_delay': timedelta(minutes=2),  # Delay between retry attempts
    'retry_on_timeout': True
}

dag = DAG(
    'edw-datalake-yardi-reporting-server-load',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=20,
    schedule='15 08 * * *',
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    tags=["Financial_dag"]
)


def check_s3_files_have_data(bucket_name, prefix):
    """
    Check if files in an S3 bucket location contain data.
    Args:
        bucket_name (str): The name of the S3 bucket.
        prefix (str): The folder or file prefix in the S3 bucket.
    Returns:
        bool: True if at least one file contains data, False otherwise.
    """
    s3_client = boto3.client('s3')

    try:
        # List all objects under the specified prefix
        response = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=prefix)

        if 'Contents' not in response:
            logging.info(f"No files found in bucket '{bucket_name}' with prefix '{prefix}'.")
            return False

        # Check the size of each file
        for obj in response['Contents']:
            file_size = obj['Size']
            if file_size > 0:
                logging.info(f"File '{obj['Key']}' contains data (size: {file_size} bytes).")
                return True
            else:
                logging.info(f"File '{obj['Key']}' is empty (size: {file_size} bytes).")

        # If no file contains data
        return False

    except Exception as e:
        logging.error(f"An error occurred: {str(e)}")
        return False


def get_snowflake_values(env):
    snowflake_config = {
        'dev': {'database': 'DEV_RZ'},
        'qa': {'database': 'QA_RZ'},
        'prod': {'database': 'PROD_RZ'}
    }[env.lower()]
    database_name = snowflake_config['database']

    snf_database = database_name
    snf_schema = Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")
    snf_stg_schema = 'YARDI_STAGING'
    return snf_database, snf_schema, snf_stg_schema


def get_snowflake_cursor(env):
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    if env.upper() in ["DEV", "QA"]:
        snf_warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        snf_warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'
    snf_role = f"SVC_{env.upper()}_ETL_ROLE"
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

    # Parameters to retrieve from SSM
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': snf_warehouse,
              'database': snf_database,
              'schema': Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE"),
              'snowflake_role': snf_role
              }

    cursor = SnowflakeCursor(params)
    return cursor


def get_from_to_date(table_requested):
    logging.info('Extracting date')
    env = Variable.get("env")

    # Getting the snowflake cursor and the values depending on the env
    cursor = get_snowflake_cursor(env)
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

    cursor.execute(
        "select JOB_FROM from " + snf_database + "." + snf_stg_schema +
        "." + "GLUE_DATE_PARAMS where JOB_TABLE ='" + table_requested +
        "';")
    JOB_FROM = cursor.fetchone()[0]
    logging.info(JOB_FROM)
    cursor.execute("select JOB_TO from " + snf_database + "." +
                   snf_stg_schema + "." +
                   "GLUE_DATE_PARAMS where JOB_TABLE ='" +
                   table_requested + "';")
    JOB_TO = cursor.fetchone()[0]
    logging.info(JOB_TO)
    cursor.execute(
        "select JOB_RUN from " + snf_database + "." + snf_stg_schema +
        "." + "GLUE_DATE_PARAMS where JOB_TABLE ='" + table_requested +
        "';")
    JOB_RUN = cursor.fetchone()[0]
    cursor.close()
    logging.info(JOB_RUN)
    logging.info('passing data params')
    # return start and end dates
    return JOB_FROM, JOB_TO, env, JOB_RUN


def monitor_glue_job(client, gluejobname, run_id):
    """
    Monitors the Glue job status until completion.

    :param client: Boto3 Glue client.
    :param gluejobname: The name of the Glue job.
    :param run_id: The Glue job run ID.
    :return: The final status of the Glue job.
    """
    get_job_info = client.get_job_run(
        JobName=gluejobname, RunId=run_id)
    status = get_job_info['JobRun']['JobRunState']
    logging.info(f"Job Status: {status}")

    while status not in ['STOPPED', 'FAILED', 'SUCCEEDED']:
        time.sleep(30)
        get_job_info = client.get_job_run(
            JobName=gluejobname, RunId=run_id)
        status = get_job_info['JobRun']['JobRunState']
        logging.info(f"Job Status: {status}")

    return status


# Main function to run jobs in parallel and wait for completion
def run_glue_jobs_in_parallel(initial_year_or_noofmonths,
                              load_type, job_name, arguments, table_name=None):

    if load_type.lower() == 'full':
        years_or_monthnos = list(range(int(initial_year_or_noofmonths),
                                       datetime.now().year + 1))
    else:
        years_or_monthnos = list(range(1, int(initial_year_or_noofmonths) + 1))

    job_run_ids = []

    def start_glue_job(job_name, arguments, year_or_monthno):
        try:
            arguments['--YEAR_OR_MONTHNO'] = str(year_or_monthno)

            session = boto3.session.Session()
            glue_client = session.client('glue')
            job_run_id = glue_client.start_job_run(JobName=job_name,
                                                   Arguments=arguments)
            return job_run_id['JobRunId']
        except ClientError as e:
            raise Exception(f"client error in run_glue_job: {e.__str__()}")
        except Exception as e:
            raise Exception(f"Unexpected error in run_glue_job: {e.__str__()}")

    # Run Glue jobs in parallel using ThreadPoolExecutor
    with concurrent.futures.ThreadPoolExecutor() as executor:
        future_to_year = {executor.submit(start_glue_job, job_name,
                                          arguments.copy(),
                                          year_or_monthno): year_or_monthno for year_or_monthno in years_or_monthnos}

        # Collect job run IDs
        for future in concurrent.futures.as_completed(future_to_year):
            year_or_monthno = future_to_year[future]
            try:
                job_run_id = future.result()
                job_run_ids.append((year_or_monthno, job_run_id))
                logging.info(f"Job for year or month no {year_or_monthno} started with {job_run_id}")
            except Exception as exc:
                raise Exception(f"Job for year or month no {year_or_monthno} failed to start: {exc}")

    # Check status of all jobs
    client = boto3.client('glue', region_name='us-east-1')
    for years_or_monthnos, job_run_id in job_run_ids:
        status = monitor_glue_job(client, job_name, job_run_id)
        if status != 'SUCCEEDED':
            raise Exception(f"Job for {years_or_monthnos} failed with status: {status}")
        logging.info(f"Job for year or month {years_or_monthnos} completed with status: {status}")


def delete_s3_files(bucket_name, prefix):
    """
    Generic function to delete files of a certain type from a specific S3 directory.

    :param bucket_name: Name of the S3 bucket
    :param prefix: Directory in the S3 bucket (e.g., 'folder/subfolder/')
    """
    s3 = boto3.client('s3')

    # List objects in the specified S3 directory
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=prefix)

    # Check if there are any files in the directory
    if response["KeyCount"] != 0:
        files_in_folder = response["Contents"]
        files_to_delete = []
        for f in files_in_folder:
            files_to_delete.append({"Key": f["Key"]})
        logging.info("files to delete " + str(files_to_delete))
        delete_response = s3.delete_objects(
            Bucket=bucket_name,
            Delete={"Objects": files_to_delete}
        )
        logging.info("Delete response is " + str(delete_response))
    else:
        logging.info(f"No files found in {prefix}")


def run_glue_jobs_in_parallel_using_mod(no_of_partitions, job_name, arguments):
    partiton_no_list = list(range(0, int(no_of_partitions)))
    job_run_ids = []

    def start_glue_job(job_name, arguments, partition_no):
        try:
            arguments['--NO_OF_PARTITIONS'] = str(no_of_partitions)
            arguments['--PARTITION_NO'] = str(partition_no)
            session = boto3.session.Session()
            glue_client = session.client('glue')
            job_run_id = glue_client.start_job_run(JobName=job_name,
                                                   Arguments=arguments)
            return job_run_id['JobRunId']
        except ClientError as e:
            raise Exception(f"client error in run_glue_job: {e.__str__()}")
        except Exception as e:
            raise Exception(f"Unexpected error in run_glue_job: {e.__str__()}")

    # Run Glue jobs in parallel using ThreadPoolExecutor
    with concurrent.futures.ThreadPoolExecutor() as executor:
        future_to_year = {executor.submit(start_glue_job, job_name,
                                          arguments.copy(),
                                          partition_no): partition_no for partition_no in partiton_no_list}

        # Collect job run IDs
        for future in concurrent.futures.as_completed(future_to_year):
            partition_no = future_to_year[future]
            try:
                job_run_id = future.result()
                job_run_ids.append((partition_no, job_run_id))
                logging.info(f"Job for partition no {partition_no} started with {job_run_id}")
            except Exception as exc:
                raise Exception(f"Job for partition no {partition_no} failed to start: {exc}")

    # Check status of all jobs
    client = boto3.client('glue', region_name='us-east-1')
    for partion_no, job_run_id in job_run_ids:
        status = monitor_glue_job(client, job_name, job_run_id)
        if status != 'SUCCEEDED':
            raise Exception(f"Job for {partion_no} failed with status: {status}")
        logging.info(f"Job for partition {partion_no} completed with status: {status}")


def run_glue_detail():
    detail_table_params = Variable.get("detail_load_params", default_var={}, deserialize_json=True)
    no_of_partitions = detail_table_params.get('no_of_partitions')
    day_of_month = detail_table_params.get('day_of_month_for_full_load')

    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('DETAIL')

    if JOB_RUN == 'Y':
        env = Variable.get("env").lower()
        job_name = f'edw-datalake-yardi-detail-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id, '--TASK_ID': 'load_detail_table'}
        if day_of_month == str(datetime.now().day):
            delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/detail/')
            arguments['--LOAD_TYPE'] = 'FULL'
            run_glue_jobs_in_parallel_using_mod(no_of_partitions, job_name, arguments)
        else:
            logging.info('The current day is not set for the full load, so skipping')


def run_sp_detail(**kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('DETAIL')
    detail_table_params = Variable.get("detail_load_params", default_var={}, deserialize_json=True)
    day_of_month = detail_table_params.get('day_of_month_for_full_load')

    if JOB_RUN == 'Y':
        if day_of_month == str(datetime.now().day):
            content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/detail/')
            if content_in_files:
                cursor = get_snowflake_cursor(env)
                snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "DETAIL('{}')".format('FULL')
                cursor.execute(query)
                cursor.close()
            else:
                raise AirflowException("Intentionally failing the DAG at this point.")
        else:
            logging.info('The current day is not set for the full load, so skipping')


def run_glue_trans():
    trans_table_params = Variable.get("trans_load_params", default_var={}, deserialize_json=True)
    no_of_partitions = trans_table_params.get('no_of_partitions')
    days_for_full_load = trans_table_params.get('day_of_month_for_full_load')
    server = trans_table_params.get('server')
    no_of_months = trans_table_params.get('no_of_months_for_incremental')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('TRANS')

    # if JOB_RUN == 'Y':
    env = Variable.get("env").lower()

    job_name = f'edw-datalake-yardi-trans-{env}-invh'
    arguments = {'--DAG_ID': dag.dag_id, '--TASK_ID': 'load_trans_table'}

    if JOB_RUN == 'Y' and datetime.now().day in days_for_full_load:
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/trans/')
        arguments['--LOAD_TYPE'] = 'FULL'
        arguments['--NO_OF_MONTHS'] = str(no_of_months)
        arguments['--SERVER'] = 'REPORTING'
        run_glue_jobs_in_parallel_using_mod(no_of_partitions, job_name, arguments)
    elif JOB_RUN == 'Y' and (server == 'REPORTING' or int(no_of_months) > 6):
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/trans/')
        arguments['--LOAD_TYPE'] = 'INCREMENTAL'
        arguments['--NO_OF_MONTHS'] = str(no_of_months)
        arguments['--SERVER'] = 'REPORTING'
        run_glue_jobs_in_parallel_using_mod(no_of_partitions, job_name, arguments)
    else:
        logging.info('The current day is not set for the full load, so skipping')


def run_sp_trans(**kwargs):
    trans_table_params = Variable.get("trans_load_params", default_var={}, deserialize_json=True)
    day_of_month = trans_table_params.get('day_of_month_for_full_load')
    server = trans_table_params.get('server')
    no_of_months = trans_table_params.get('no_of_months_for_incremental')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('TRANS')

    if JOB_RUN == 'Y':
        # Calling the particular table stored procedure
        snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
        if datetime.now().day in day_of_month:
            content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/trans/')
            if content_in_files:
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "trans('{}',{})".format('FULL', '0')
                cursor = get_snowflake_cursor(env)
                cursor.execute(query)
                cursor.close()
            else:
                raise AirflowException("Intentionally failing the DAG at this point.")
        elif server == 'REPORTING' or int(no_of_months) > 6:
            content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/trans/')
            if content_in_files:
                cursor = get_snowflake_cursor(env)
                snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "trans('{}',{})".format('INCREMENTAL', no_of_months)
                cursor.execute(query)
                cursor.close()
            else:
                raise AirflowException("Intentionally failing the DAG at this point.")
        else:
            logging.info('The current day is not set for the full load, so skipping')


def run_glue_gldetail():
    gldetail_fullload_params = Variable.get("gldetail_load_params", default_var={}, deserialize_json=True)
    day_of_month = gldetail_fullload_params.get('day_of_month_for_full_load')
    load_initial_year = gldetail_fullload_params.get('initial_year_for_full_load')
    server = gldetail_fullload_params.get('server')
    no_of_months = gldetail_fullload_params.get('no_of_months_for_incremental')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('GLDETAIL')
    env = Variable.get("env").lower()

    logging.info("current day of month is " + str(datetime.now().day))

    job_name = f'edw-datalake-yardi-gldetail-{env}-invh'
    arguments = {'--DAG_ID': dag.dag_id, '--TASK_ID': 'load_gldetail_table'}

    if JOB_RUN == 'Y' and datetime.now().day in day_of_month:
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gldetail/')
        arguments['--LOAD_TYPE'] = 'FULL'
        arguments['--SERVER'] = 'REPORTING'
        run_glue_jobs_in_parallel(load_initial_year, 'FULL', job_name, arguments)
    elif JOB_RUN == 'Y' and (server == 'REPORTING' or int(no_of_months) > 6):
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gldetail/')
        arguments['--LOAD_TYPE'] = 'INCREMENTAL'
        arguments['--SERVER'] = 'REPORTING'
        run_glue_jobs_in_parallel(no_of_months, 'INCREMENTAL', job_name, arguments)
    else:
        logging.info('The current day is not set for the full load, so skipping')


def run_sp_gldetail(**kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('GLDETAIL')
    gldetail_fullload_params = Variable.get("gldetail_load_params", default_var={}, deserialize_json=True)
    day_of_month = gldetail_fullload_params.get('day_of_month_for_full_load')
    server = gldetail_fullload_params.get('server')
    no_of_months = gldetail_fullload_params.get('no_of_months_for_incremental')

    if JOB_RUN == 'Y':
        if datetime.now().day in day_of_month:
            content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gldetail/')
            if content_in_files:
                snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

                # Calling the particular table stored procedure
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "GLDETAIL_MERGE('{}',{})".format('FULL', '0')
                cursor = get_snowflake_cursor(env)
                cursor.execute(query)
                cursor.close()
            else:
                raise AirflowException("Intentionally failing the DAG at this point.")
        elif server == 'REPORTING' or int(no_of_months) > 6:
            content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gldetail/')
            if content_in_files:
                cursor = get_snowflake_cursor(env)
                snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "GLDETAIL_MERGE('{}',{})".format('INCREMENTAL', no_of_months)
                cursor.execute(query)
                cursor.close()
            else:
                raise AirflowException("Intentionally failing the DAG at this point.")
        else:
            logging.info('The current day is not set for the full load, so skipping')


def run_glue_gltotal():
    gltotal_table_params = Variable.get("gltotal_load_params", default_var={}, deserialize_json=True)
    # no_of_partitions = gltotal_table_params.get('no_of_full_load_partitions')
    load_initial_year = gltotal_table_params.get('initial_year_for_full_load')
    days_for_full_load = gltotal_table_params.get('day_of_month_for_full_load')
    days_for_incremental_load = gltotal_table_params.get('day_of_month_for_incremental_load')
    server = gltotal_table_params.get('server')
    no_of_months = gltotal_table_params.get('no_of_months_for_incremental')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('GLTOTAL')

    # glue job default arguments
    env = Variable.get("env").lower()
    job_name = f'edw-datalake-yardi-gltotal-{env}-invh'
    arguments = {'--DAG_ID': dag.dag_id, '--TASK_ID': 'load_gltotal_table'}

    if JOB_RUN == 'Y' and datetime.now().day in days_for_incremental_load:
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gltotal/')
        arguments['--LOAD_TYPE'] = 'INCREMENTAL'
        arguments['--SERVER'] = 'REPORTING'
        run_glue_jobs_in_parallel(no_of_months, 'INCREMENTAL', job_name, arguments, table_name='GLTOTAL')
    elif JOB_RUN == 'Y' and datetime.now().day in days_for_full_load:
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gltotal/')
        arguments['--LOAD_TYPE'] = 'FULL'
        arguments['--SERVER'] = 'REPORTING'
        run_glue_jobs_in_parallel(load_initial_year, 'FULL', job_name, arguments, table_name='GLTOTAL')
    elif JOB_RUN == 'Y' and (server == 'REPORTING' or int(no_of_months) > 6):
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gltotal/')
        arguments['--LOAD_TYPE'] = 'INCREMENTAL'
        arguments['--SERVER'] = 'REPORTING'
        no_of_months = "6" if int(no_of_months) > 6 else no_of_months
        run_glue_jobs_in_parallel(no_of_months, 'INCREMENTAL', job_name, arguments, table_name='GLTOTAL')
    else:
        logging.info('The current day is not set for the full load, so skipping')


def run_sp_gltotal(**kwargs):
    gltotal_table_params = Variable.get("gltotal_load_params", default_var={}, deserialize_json=True)
    day_of_month = gltotal_table_params.get('day_of_month_for_full_load')
    no_of_months = gltotal_table_params.get('no_of_months_for_incremental')
    days_for_incremental_load = gltotal_table_params.get('day_of_month_for_incremental_load')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('GLTOTAL')
    server = gltotal_table_params.get('server')

    if JOB_RUN == 'Y' and datetime.now().day in day_of_month and datetime.now().day not in days_for_incremental_load:
        # Calling the particular table stored procedure
        snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gltotal/')
        if content_in_files:
            query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                "gltotal('{}',{})".format('FULL', no_of_months)
            cursor = get_snowflake_cursor(env)
            cursor.execute(query)
            cursor.close()
        else:
            raise AirflowException("Intentionally failing the DAG at this point.")
    elif JOB_RUN == 'Y' and (datetime.now().day in days_for_incremental_load or int(no_of_months) > 6 or server == 'REPORTING'):
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gltotal/')
        if content_in_files:
            # Calling the particular table stored procedure
            cursor = get_snowflake_cursor(env)
            snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
            if datetime.now().day not in days_for_incremental_load and int(no_of_months) > 6:
                no_of_months = "6"
            query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                "gltotal('{}',{})".format('INCREMENTAL', no_of_months)
            cursor.execute(query)
            cursor.close()
        else:
            raise AirflowException("Intentionally failing the DAG at this point.")
    else:
        logging.info('The current day is not set for the full load, so skipping')


def othertablegluesp(tablename):
    tablename = tablename.lower()
    glue_callable_name = f"run_glue_{tablename}"
    sp_callable_name = f"run_sp_{tablename}"

    glue_callable = globals().get(glue_callable_name)
    sp_callable = globals().get(sp_callable_name)

    if not glue_callable or not sp_callable:
        raise ValueError(f"Callable(s) not found for table '{tablename}'")

    glue_task = PythonOperator(
        task_id=f"glue_{tablename}",
        python_callable=glue_callable,
        retries=1,
        provide_context=True,
        dag=dag
    )

    sp_task = PythonOperator(
        task_id=f"sp_{tablename}",
        python_callable=sp_callable,
        retries=1,
        provide_context=True,
        dag=dag
    )

    return glue_task, sp_task


def reporting_server_refresh_check(**kwargs):
    env = Variable.get("env").lower()
    bucket = f'datalake-data-and-analytics-{env}-invh'
    prefix = 'yardi-ingestion/reporting_server_refresh_check/'

    param_gluerun(env, **kwargs)

    if not check_file_condition(bucket, prefix):
        logging.info("Condition not met. Waiting for 15 minutes before retrying...")
        time.sleep(900)
        param_gluerun(env, **kwargs)
        if check_file_condition(bucket, prefix):
            logging.info("Preferred value found in the file.")
        else:
            raise AirflowException("Intentionally failing the DAG at this point.")
    else:
        logging.info("Preferred value found in the file.")


def get_first_line_from_file(bucket, prefix):
    s3 = boto3.client("s3")

    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
    # Check if there are any objects in the response
    if "Contents" not in response or not response["Contents"]:
        return ""

    file_key = response["Contents"][0]["Key"]

    try:
        file_obj = s3.get_object(Bucket=bucket, Key=file_key)
        first_line = file_obj["Body"].read().decode("utf-8").split("\n")[0].strip()
        return first_line
    except Exception as e:
        print(f"Error reading file: {e}")
        return ""


def check_file_condition(bucket, prefix):
    """Helper function to check if the file contains the preferred value."""
    first_line = get_first_line_from_file(bucket, prefix)
    todaysdate = dt.now().strftime("%m/%d/%Y")
    logging.info("first line is " + first_line.strip('"').lower())
    return first_line.strip('"').lower() == "newco live7s" or first_line.strip('"').lower() == f"reports {todaysdate}"


def param_gluerun(env, **kwargs):
    arguments = {
        '--DAG_ID': kwargs['dag'].dag_id,
        '--TASK_ID': 'load_param_trigger_check'
    }
    try:
        # Glue Job Operator
        run_glue_job = GlueJobOperator(
            task_id='load_param_trigger_check',
            job_name=f'edw-datalake-yardi-reporting-server-refresh-check-{env}-invh',
            script_args=arguments,
            region_name='us-east-1',
            wait_for_completion=True
        )
        run_glue_job.execute(context=kwargs)
    except Exception as e:
        # Log the error with details
        logging.error(f"An error occurred during the Glue job execution: {str(e)}")
        raise e


def create_glue_sp_task_chain(dag):
    all_start_dummies = []
    all_end_dummies = []

    start_load_initial = DummyOperator(task_id="start_load_initial", dag=dag)
    end_load_initial = DummyOperator(task_id="end_load_initial", dag=dag)

    table_threads = [
        [  # Thread 1
            {'table': 'DETAIL', 'prefix': 'detail', 'incremental': False}
        ],
        [  # Thread 2
            {'table': 'TRANS', 'prefix': 'trans', 'incremental': False}
        ],
        [  # Thread 3
            {'table': 'GLDETAIL', 'prefix': 'gldetail', 'incremental': False}
        ],
        [  # Thread 4
            {'table': 'GLTOTAL', 'prefix': 'gltotal', 'incremental': False}
        ]
    ]

    for thread_index, table_group in enumerate(table_threads):
        thread_start = DummyOperator(task_id=f"start_load_{thread_index + 1}", dag=dag)
        thread_end = DummyOperator(task_id=f"end_load_{thread_index + 1}", dag=dag)

        all_start_dummies.append(thread_start)
        all_end_dummies.append(thread_end)

        previous_task = thread_start

        for cfg in table_group:
            if cfg['table'] in ("TRANS", "DETAIL", "GLDETAIL", "GLTOTAL"):
                glue_task, sp_task = othertablegluesp(cfg['table'])

            previous_task >> glue_task >> sp_task
            previous_task = sp_task

        previous_task >> thread_end

    for thread_start in all_start_dummies:
        start_load_initial >> thread_start
    for thread_end in all_end_dummies:
        thread_end >> end_load_initial

    return start_load_initial, end_load_initial


reporting_server_refresh_check = PythonOperator(
    task_id='reporting_server_refresh_check',
    python_callable=reporting_server_refresh_check,
    retries=1,
    provide_context=True,
    dag=dag
)

run_edw_datalake_yardi_ingestion_load_dag = TriggerDagRunOperator(
    task_id='run_edw_datalake_yardi_ingestion_load_dag',
    trigger_dag_id='edw-datalake-yardi-ingestion-load',
    wait_for_completion=False,
    dag=dag
)

start_load = DummyOperator(task_id="start_load", dag=dag)
end_load = DummyOperator(task_id="end_load", dag=dag)

start_load_initial, end_load_initial = create_glue_sp_task_chain(dag)

start_load >> reporting_server_refresh_check >> start_load_initial
end_load_initial >> run_edw_datalake_yardi_ingestion_load_dag >> end_load
