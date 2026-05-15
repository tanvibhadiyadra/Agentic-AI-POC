import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert
import time
from custom.common.email_alert import email_on_success
import pendulum
from datetime import timedelta
from custom.common.snowflake_audit import snowflake_audit
from datetime import datetime
from botocore.exceptions import ClientError
import concurrent.futures
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import smtplib
from airflow.configuration import conf
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.operators.python import BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,  # Global retry configuration for the entire DAG
    'retry_delay': timedelta(minutes=2),  # Delay between retry attempts
    'retry_on_timeout': True
}

dag = DAG(
    'edw-yardi-incremental-etl-load',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=20,
    schedule_interval={
        'prod': '10 05 * * *',
        'qa': '30 09 * * *'}.get(Variable.get("env").lower(), '30 07 * * *'),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    tags=["Financial_dag"]
)
# ---------------------------------
# Downstream Flow Control Variable
# ---------------------------------

main_flow = Variable.get("yardi-downstream-flow-control", deserialize_json=True)


def check_flag(flag_name, run_task, skip_task):
    value = main_flow.get(flag_name, "yes").lower()
    return run_task if value == "yes" else skip_task


# get smtplib object using airflow config details
def _get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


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


def email_trigger(**kwargs):
    env = Variable.get("env").lower()

    html_content = """
        <html>
            <head>
                <style>
                    {
                        font-family: Arial, sans-serif;
                    }
                    table {
                        border-collapse: collapse;
                        width: 50%;
                    }
                    th, td {
                        border: 1px solid #dddddd;
                        text-align: left;
                        padding: 8px;
                    }
                    th {
                        background-color: #f2f2f2;
                    }
                    h1 {
                        color: #007BFF;
                    }
                    p {
                        font-size: 16px;
                    }
                </style>
            </head>
            <body>
                <h1>List of tables with no changes in today's run (""" + env.upper() + """)</h1>
                <p>Please find the tables below for edw-yardi-incremental-etl-load DAG.</p>
                <table>
                    <tr>
                        <th>Table Name</th>
                        <th>Load Type</th>
                    </tr>
    """

    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list') or []
    for entry in no_data_table_list:
        table_name = entry.get('table_name')
        load_type = entry.get('load_type', 'N/A')
        html_content += f"<tr><td>{table_name}</td><td>{load_type}</td></tr>\n"

    html_content += """
                </table>
                <p>Thank You</p>
            </body>
        </html>
    """

    recipients = Variable.get("EDW_ALERT_EMAIL")

    if len(no_data_table_list) > 0:
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        msg = MIMEMultipart('alternative')
        msg['Subject'] = 'No changes found in YARDI for some tables in todays load -  ' + env.upper()
        msg['From'] = smtp_from
        mime_body = MIMEText(html_content, 'html')
        msg.attach(mime_body)
        obj.sendmail(to_addrs=recipients, from_addr=smtp_from, msg=msg.as_string())
        obj.quit()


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


def call_table_sp(table_requested):
    logging.info(f'Calling the SP for {table_requested}')

    # Getting the snowflake cursor and the values depending on the env
    env = Variable.get("env")
    cursor = get_snowflake_cursor(env)
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
    s = snowflake_audit()
    s.start_audit(cursor, table_requested, snf_schema,
                  dag.dag_id, 'copy_data')
    query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
            table_requested + "()"
    cursor.execute(query)
    cursor.close()
    logging.info(f'Completed calling SP for {table_requested}')


def update_job_params(table_requested):

    # Getting the snowflake cursor and the values depending on the env
    env = Variable.get("env")
    cursor = get_snowflake_cursor(env)
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

    logging.info(f'updating the job params for the table {table_requested}')
    cursor.execute("CALL " + snf_database + "." + snf_stg_schema +
                   ".SP_UPDATE_JOB_PARAMS('" + table_requested + "')")
    cursor.close()
    logging.info(f'Updated  the job params for the table {table_requested}')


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
                              load_type, job_name, arguments):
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


def run_glue_job_generic(table_name, job_prefix, incremental=False, **kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date(table_name)
    env = env.lower()

    if JOB_RUN == 'Y':
        gluejobname = f'edw-datalake-yardi-{job_prefix}-{env}-invh'
        arguments = {
            '--DAG_ID': kwargs['dag'].dag_id,
            '--TASK_ID': kwargs['task'].task_id
        }
        if incremental:
            arguments['--FROM_DATE'] = str(JOB_FROM)
            arguments['--TO_DATE'] = str(JOB_TO)

        operator = GlueJobOperator(
            task_id=kwargs['task'].task_id,
            job_name=gluejobname,
            script_args=arguments,
            region_name='us-east-1',
            wait_for_completion=True
        )
        operator.execute(context=kwargs)

        if incremental:
            update_job_params(table_name)


def run_snowflake_sp_generic(table_name, incremental=False, **kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date(table_name)
    env = env.lower()

    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')

    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(
            f'datalake-data-and-analytics-{env}-invh',
            f'yardi-ingestion/{table_name.lower()}/'
        )
        if content_in_files:
            call_table_sp(table_name)
        else:
            load_type = 'INCREMENTAL' if incremental else 'FULL'
            no_data_table_list.append({'table_name': table_name, 'load_type': load_type})
            kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def run_glue_detail(**kwargs):
    detail_table_params = Variable.get("detail_load_params", default_var={}, deserialize_json=True)
    day_of_month = detail_table_params.get('day_of_month_for_full_load')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('DETAIL')

    if JOB_RUN == 'Y':
        env = Variable.get("env").lower()
        job_name = f'edw-datalake-yardi-detail-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_detail_table',
                     '--LOAD_TYPE': 'INCREMENTAL',
                     '--NO_OF_PARTITIONS': '0',
                     '--PARTITION_NO': '0',
                     '--FROM_DATE': str(JOB_FROM),
                     '--TO_DATE': str(JOB_TO)}

        if datetime.now().day not in day_of_month:
            delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/detail/')

            operator = GlueJobOperator(
                task_id=kwargs['task'].task_id,
                job_name=job_name,
                script_args=arguments,
                region_name='us-east-1',
                wait_for_completion=True)
            operator.execute(context=kwargs)
            update_job_params('DETAIL')
        else:
            logging.info('Since the day is equal, skipping this')


def run_sp_detail(**kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('DETAIL')
    detail_table_params = Variable.get("detail_load_params", default_var={}, deserialize_json=True)
    day_of_month = detail_table_params.get('day_of_month_for_full_load')
    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')

    if JOB_RUN == 'Y':
        if datetime.now().day not in day_of_month:
            content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/detail/')
            if content_in_files:
                cursor = get_snowflake_cursor(env)
                snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "DETAIL('{}')".format('INCREMENTAL')
                cursor.execute(query)
                cursor.close()
            else:
                no_data_table_list.append({'table_name': 'DETAIL', 'load_type': 'INCREMENTAL'})
                kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)
        else:
            logging.info('The current day is not set for the full load, so skipping')


def run_glue_trans():
    trans_table_params = Variable.get("trans_load_params", default_var={}, deserialize_json=True)
    no_of_partitions = trans_table_params.get('no_of_partitions')
    day_of_month = trans_table_params.get('day_of_month_for_full_load')
    no_of_months = trans_table_params.get('no_of_months_for_incremental')
    server = trans_table_params.get('server')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('TRANS')

    if JOB_RUN == 'Y':
        env = Variable.get("env").lower()
        job_name = f'edw-datalake-yardi-trans-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_trans_table'}

        if datetime.now().day not in day_of_month and server == 'Live' and int(no_of_months) <= 6:
            delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/trans/')
            arguments['--LOAD_TYPE'] = 'INCREMENTAL'
            arguments['--NO_OF_MONTHS'] = str(no_of_months)
            arguments['--SERVER'] = server
            run_glue_jobs_in_parallel_using_mod(no_of_partitions, job_name, arguments)
        else:
            logging.info('Since the day is equal, skipping this')


def run_sp_trans(**kwargs):
    trans_table_params = Variable.get("trans_load_params", default_var={}, deserialize_json=True)
    day_of_month = trans_table_params.get('day_of_month_for_full_load')
    no_of_months = trans_table_params.get('no_of_months_for_incremental')
    server = trans_table_params.get('server')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('TRANS')
    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')

    if JOB_RUN == 'Y':
        if datetime.now().day not in day_of_month and server == 'Live' and int(no_of_months) <= 6:
            content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/trans/')
            if content_in_files:
                cursor = get_snowflake_cursor(env)
                snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "trans('{}',{})".format('INCREMENTAL', no_of_months)
                cursor.execute(query)
                cursor.close()
            else:
                no_data_table_list.append({'table_name': 'TRANS', 'load_type': 'INCREMENTAL'})
                kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def run_glue_camrule():
    camrule_params = Variable.get("camrule_load_params", default_var={}, deserialize_json=True)
    no_of_partitions = camrule_params.get('no_of_partitions')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('CAMRULE')
    if JOB_RUN == 'Y':
        env = Variable.get("env").lower()

        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/camrule/')
        job_name = f'edw-datalake-yardi-camrule-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_camrule_table'}
        run_glue_jobs_in_parallel_using_mod(no_of_partitions, job_name, arguments)


def run_sp_camrule(**kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('CAMRULE')

    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/camrule/')
        cursor = get_snowflake_cursor(env)
        snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

        task_instance = kwargs['task_instance']
        no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')

        if content_in_files:
            query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                "CAMRULE()"
            cursor.execute(query)
            cursor.close()
        else:
            no_data_table_list.append({'table_name': 'CAMRULE', 'load_type': 'FULL'})
            kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def run_glue_gldetail():
    gldetail_fullload_params = Variable.get("gldetail_load_params", default_var={}, deserialize_json=True)
    day_of_month = gldetail_fullload_params.get('day_of_month_for_full_load')
    no_of_months = gldetail_fullload_params.get('no_of_months_for_incremental')
    server = gldetail_fullload_params.get('server')

    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('GLDETAIL')
    if JOB_RUN == 'Y':
        env = Variable.get("env").lower()
        if datetime.now().day not in day_of_month and server == 'Live' and int(no_of_months) <= 6:
            delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gldetail/')
            logging.info("current day of month is " + str(datetime.now().day))

            job_name = f'edw-datalake-yardi-gldetail-{env}-invh'
            arguments = {'--DAG_ID': dag.dag_id,
                         '--TASK_ID': 'load_gldetail_table'}
            arguments['--LOAD_TYPE'] = 'INCREMENTAL'
            arguments['--SERVER'] = server
            run_glue_jobs_in_parallel(no_of_months, 'INCREMENTAL', job_name, arguments)


def run_sp_gldetail(**kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('GLDETAIL')
    gldetail_fullload_params = Variable.get("gldetail_load_params", default_var={}, deserialize_json=True)
    day_of_month = gldetail_fullload_params.get('day_of_month_for_full_load')
    no_of_months = gldetail_fullload_params.get('no_of_months_for_incremental')
    server = gldetail_fullload_params.get('server')

    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')

    if JOB_RUN == 'Y':
        if datetime.now().day not in day_of_month and server == 'Live' and int(no_of_months) <= 6:
            content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gldetail/')
            if content_in_files:
                snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
                cursor = get_snowflake_cursor(env)
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "GLDETAIL_MERGE('{}',{})".format('INCREMENTAL', no_of_months)
                cursor.execute(query)
                cursor.close()
            else:
                no_data_table_list.append({'table_name': 'GLDETAIL', 'load_type': 'INCREMENTAL'})
                kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def run_glue_prospect(**kwargs):
    prospect_fullload_params = Variable.get("prospect_load_params", default_var={}, deserialize_json=True)
    day_of_week = prospect_fullload_params.get('day_of_week_for_full_load')
    no_of_partitions = prospect_fullload_params.get('no_of_partitions')

    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('PROSPECT')
    if JOB_RUN == 'Y':
        env = Variable.get("env").lower()

        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/prospect/')
        logging.info("current day of week is " + str(datetime.now().day))

        job_name = f'edw-datalake-yardi-prospect-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_prospect_table'}

        if day_of_week == str(datetime.now().weekday()):
            arguments['--LOAD_TYPE'] = 'FULL'
            run_glue_jobs_in_parallel_using_mod(no_of_partitions, job_name, arguments)
        else:
            arguments['--LOAD_TYPE'] = 'INCREMENTAL'
            arguments['--FROM_DATE'] = str(JOB_FROM)
            arguments['--TO_DATE'] = str(JOB_TO)
            operator = GlueJobOperator(
                task_id=kwargs['task'].task_id,
                job_name=job_name,
                script_args=arguments,
                region_name='us-east-1',
                wait_for_completion=True)
            operator.execute(context=kwargs)
        update_job_params('PROSPECT')


def run_sp_prospect(**kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('PROSPECT')
    prospect_fullload_params = Variable.get("prospect_load_params", default_var={}, deserialize_json=True)
    day_of_week = prospect_fullload_params.get('day_of_week_for_full_load')

    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')

    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/prospect/')
        cursor = get_snowflake_cursor(env)
        if content_in_files:
            snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
            if day_of_week == str(datetime.now().weekday()):
                # Calling the particular table stored procedure
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "PROSPECT('{}')".format('FULL')
                cursor.execute(query)
            else:
                query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "PROSPECT('{}')".format('INCREMENTAL')
                cursor.execute(query)
        else:
            if day_of_week == str(datetime.now().day):
                no_data_table_list.append({'table_name': 'PROSPECT', 'load_type': 'FULL'})
            else:
                no_data_table_list.append({'table_name': 'PROSPECT', 'load_type': 'INCREMENTAL'})
            kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)
        cursor.close()


def run_glue_gltotal():
    gltotal_table_params = Variable.get("gltotal_load_params", default_var={}, deserialize_json=True)
    day_of_month_for_full_load = gltotal_table_params.get('day_of_month_for_full_load')
    day_of_month_for_incremental_load = gltotal_table_params.get('day_of_month_for_incremental_load')
    no_of_months = gltotal_table_params.get('no_of_months_for_incremental')
    server = gltotal_table_params.get('server')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('GLTOTAL')

    if JOB_RUN == 'Y' and datetime.now().day not in day_of_month_for_full_load and datetime.now().day not in day_of_month_for_incremental_load and int(no_of_months) <= 6 and server == 'Live':
        logging.info("current day of month is " + str(datetime.now().day))
        env = Variable.get("env").lower()
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gltotal/')
        job_name = f'edw-datalake-yardi-gltotal-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_gltotal_table'}
        arguments['--LOAD_TYPE'] = 'INCREMENTAL'
        arguments['--SERVER'] = server
        # run_glue_jobs_in_parallel_using_mod(no_of_partitions, job_name, arguments)
        run_glue_jobs_in_parallel(no_of_months, 'INCREMENTAL', job_name, arguments)


def run_sp_gltotal(**kwargs):
    gltotal_table_params = Variable.get("gltotal_load_params", default_var={}, deserialize_json=True)
    day_of_month_for_incremental_load = gltotal_table_params.get('day_of_month_for_incremental_load')
    day_of_month_for_full_load = gltotal_table_params.get('day_of_month_for_full_load')
    no_of_months = gltotal_table_params.get('no_of_months_for_incremental')
    server = gltotal_table_params.get('server')
    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('GLTOTAL')

    if JOB_RUN == 'Y' and datetime.now().day not in day_of_month_for_full_load and datetime.now().day not in day_of_month_for_incremental_load and int(no_of_months) <= 6 and server == 'Live':
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/gltotal/')
        if content_in_files:
            # Calling the particular table stored procedure
            cursor = get_snowflake_cursor(env)
            snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
            query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                "gltotal('{}',{})".format('INCREMENTAL', no_of_months)
            cursor.execute(query)
            cursor.close()
        else:
            no_data_table_list.append({'table_name': 'GLTOTAL', 'load_type': 'INCREMENTAL'})
            kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def run_glue_tenantaging(**kwargs):
    tenantaging_table_params = Variable.get("tenantaging_load_params", default_var={}, deserialize_json=True)
    day_of_week_for_full_load = tenantaging_table_params.get('day_of_week_for_full_load')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('TENANTAGING')
    env = Variable.get("env").lower()

    if (day_of_week_for_full_load == str(datetime.now().weekday())):
        load_type = "FULL"
    else:
        load_type = "INCREMENTAL"

    if JOB_RUN == 'Y':
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/tenantaging/')
        job_name = f'edw-datalake-yardi-tenantaging-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_tenantaging_table',
                     '--FROM_DATE': str(JOB_FROM),
                     '--TO_DATE': str(JOB_TO),
                     '--LOAD_TYPE': load_type}

        operator = GlueJobOperator(
            task_id=kwargs['task'].task_id,
            job_name=job_name,
            script_args=arguments,
            region_name='us-east-1',
            wait_for_completion=True)
        operator.execute(context=kwargs)
        update_job_params('TENANTAGING')


def run_sp_tenantaging(**kwargs):
    tenantaging_table_params = Variable.get("tenantaging_load_params", default_var={}, deserialize_json=True)
    day_of_week_for_full_load = tenantaging_table_params.get('day_of_week_for_full_load')

    if (day_of_week_for_full_load == str(datetime.now().weekday())):
        load_type = "FULL"
    else:
        load_type = "INCREMENTAL"

    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('TENANTAGING')

    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/tenantaging/')
        if content_in_files:
            # Calling the particular table stored procedure
            cursor = get_snowflake_cursor(env)
            snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
            query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "tenantaging('{}')".format(load_type)
            cursor.execute(query)
            cursor.close()

        else:
            no_data_table_list.append({'table_name': 'TENANTAGING', 'load_type': load_type})
            kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def run_glue_checkscan_charges(**kwargs):
    checkscan_charges_table_params = Variable.get("checkscan_charges_load_params", default_var={}, deserialize_json=True)
    day_of_week_for_full_load = checkscan_charges_table_params.get('day_of_week_for_full_load')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('CHECKSCAN_CHARGES')
    env = Variable.get("env").lower()

    if (day_of_week_for_full_load == str(datetime.now().weekday())):
        load_type = "FULL"
    else:
        load_type = "INCREMENTAL"

    if JOB_RUN == 'Y':
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/checkscan_charges/')
        job_name = f'edw-datalake-yardi-checkscan-charges-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_checkscan_charges_table',
                     '--FROM_DATE': str(JOB_FROM),
                     '--TO_DATE': str(JOB_TO),
                     '--LOAD_TYPE': load_type}

        operator = GlueJobOperator(
            task_id=kwargs['task'].task_id,
            job_name=job_name,
            script_args=arguments,
            region_name='us-east-1',
            wait_for_completion=True)
        operator.execute(context=kwargs)
        update_job_params('CHECKSCAN_CHARGES')


def run_sp_checkscan_charges(**kwargs):
    checkscan_charges_table_params = Variable.get("checkscan_charges_load_params", default_var={}, deserialize_json=True)
    day_of_week_for_full_load = checkscan_charges_table_params.get('day_of_week_for_full_load')

    if (day_of_week_for_full_load == str(datetime.now().weekday())):
        load_type = "FULL"
    else:
        load_type = "INCREMENTAL"

    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('CHECKSCAN_CHARGES')

    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/checkscan_charges/')
        if content_in_files:
            # Calling the particular table stored procedure
            cursor = get_snowflake_cursor(env)
            snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
            query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "checkscan_charges('{}')".format(load_type)
            cursor.execute(query)
            cursor.close()

        else:
            no_data_table_list.append({'table_name': 'CHECKSCAN_CHARGES', 'load_type': load_type})
            kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def run_glue_camcharg(**kwargs):
    camcharg_table_params = Variable.get("camcharg_load_params", default_var={}, deserialize_json=True)
    day_of_week_for_full_load = camcharg_table_params.get('day_of_week_for_full_load')
    load_type = camcharg_table_params.get('load_type')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('CAMCHARG')
    env = Variable.get("env").lower()

    if (day_of_week_for_full_load == str(datetime.now().weekday())):
        load_type = "FULL"
    else:
        load_type = "INCREMENTAL"

    if JOB_RUN == 'Y':
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/camcharg/')
        job_name = f'edw-datalake-yardi-camcharg-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_camcharg_table',
                     '--LOAD_TYPE': load_type}
        operator = GlueJobOperator(
            task_id=kwargs['task'].task_id,
            job_name=job_name,
            script_args=arguments,
            region_name='us-east-1',
            wait_for_completion=True)
        operator.execute(context=kwargs)
        update_job_params('CAMCHARG')


def run_sp_camcharg(**kwargs):
    camcharg_table_params = Variable.get("camcharg_load_params", default_var={}, deserialize_json=True)
    day_of_week_for_full_load = camcharg_table_params.get('day_of_week_for_full_load')

    if (day_of_week_for_full_load == str(datetime.now().weekday())):
        load_type = "FULL"
    else:
        load_type = "INCREMENTAL"

    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('CAMCHARG')

    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/camcharg/')
        if content_in_files:
            # Calling the particular table stored procedure
            cursor = get_snowflake_cursor(env)
            snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
            query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "camcharg('{}')".format(load_type)
            cursor.execute(query)
            cursor.close()

        else:
            no_data_table_list.append({'table_name': 'CAMCHARG', 'load_type': load_type})
            kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def run_glue_person(**kwargs):
    person_table_params = Variable.get("person_load_params", default_var={}, deserialize_json=True)
    day_of_week_for_full_load = person_table_params.get('day_of_week_for_full_load')
    load_type = person_table_params.get('load_type')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('PERSON')
    env = Variable.get("env").lower()

    if (day_of_week_for_full_load == str(datetime.now().weekday())):
        load_type = "FULL"
    else:
        load_type = "INCREMENTAL"

    if JOB_RUN == 'Y':
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/person/')
        job_name = f'edw-datalake-yardi-person-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_person_table',
                     '--LOAD_TYPE': load_type}
        operator = GlueJobOperator(
            task_id=kwargs['task'].task_id,
            job_name=job_name,
            script_args=arguments,
            region_name='us-east-1',
            wait_for_completion=True)
        operator.execute(context=kwargs)
        update_job_params('PERSON')


def run_sp_person(**kwargs):
    person_table_params = Variable.get("person_load_params", default_var={}, deserialize_json=True)
    day_of_week_for_full_load = person_table_params.get('day_of_week_for_full_load')

    if (day_of_week_for_full_load == str(datetime.now().weekday())):
        load_type = "FULL"
    else:
        load_type = "INCREMENTAL"

    task_instance = kwargs['task_instance']
    no_data_table_list = task_instance.xcom_pull(key='no_data_table_list')
    JOB_FROM, JOB_TO, env, JOB_RUN = get_from_to_date('PERSON')

    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/person/')
        if content_in_files:
            # Calling the particular table stored procedure
            cursor = get_snowflake_cursor(env)
            snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
            query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
                    "person('{}')".format(load_type)
            cursor.execute(query)
            cursor.close()

        else:
            no_data_table_list.append({'table_name': 'PERSON', 'load_type': load_type})
            kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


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


def load_initial_config(**kwargs):
    no_data_table_list = []
    kwargs['ti'].xcom_push(key='no_data_table_list', value=no_data_table_list)


def create_glue_sp_task_chain(dag):
    all_start_dummies = []
    all_end_dummies = []

    start_load_initial = DummyOperator(task_id="start_load_initial", dag=dag)
    end_load_initial = DummyOperator(task_id="end_load_initial", dag=dag)

    table_threads = [
        [  # Thread 1
            {'table': 'TENANT_HISTORY', 'prefix': 'tenant-history', 'incremental': False}
        ],
        [  # Thread 2
            {'table': 'TRANS', 'prefix': 'trans', 'incremental': True}
        ],
        [  # Thread 3
            {'table': 'GLDETAIL', 'prefix': 'gldetail', 'incremental': False}
        ],
        [  # Thread 4
            {'table': 'CHECKSCAN_CHARGES', 'prefix': 'checkscan-charges', 'incremental': True},
            {'table': 'ACCTTREEDETAIL', 'prefix': 'accttreedetail', 'incremental': False},
            {'table': 'ACCTTREEXREF', 'prefix': 'accttreexref', 'incremental': False},
            {'table': 'DETAIL', 'prefix': 'detail', 'incremental': True}
        ],
        [  # Thread 5
            {'table': 'PROSPECT', 'prefix': 'prospect', 'incremental': True},
            {'table': 'GUESTCARD_MOGROSSINCOME', 'prefix': 'guestcard-mogrossincome', 'incremental': False},
            {'table': 'ACCTTREE', 'prefix': 'accttree', 'incremental': False}
        ],
        [  # Thread 6
            {'table': 'LEASE_HISTORY', 'prefix': 'lease-history', 'incremental': False},
            {'table': 'PREMPLOYEE', 'prefix': 'premployee', 'incremental': False}
        ],
        [  # Thread 7
            {'table': 'PERSON', 'prefix': 'person', 'incremental': True},
            {'table': 'GUESTCARD14', 'prefix': 'guestcard14', 'incremental': False},
            {'table': 'TENANTAGING', 'prefix': 'tenantaging', 'incremental': True},
            {'table': 'LEASEBUT_PROPOWNCONVERSION', 'prefix': 'leasebut-propownconversion', 'incremental': False}
        ],
        [  # Thread 8
            {'table': 'TRANSRECEIPT', 'prefix': 'transreceipt', 'incremental': False},
            {'table': 'AGENTNAMES', 'prefix': 'agentnames', 'incremental': False}
        ],
        [  # Thread 9
            {'table': 'CAMCHARG', 'prefix': 'camcharg', 'incremental': True},
            {'table': 'CAMRULE', 'prefix': 'camrule', 'incremental': True},
            {'table': 'CMPI_PAYMENT', 'prefix': 'cmpipayment', 'incremental': False}
        ],
        [  # Thread 10
            {'table': 'PMUSER', 'prefix': 'pmuser', 'incremental': False},
            {'table': 'PROPBUT27', 'prefix': 'propbut27', 'incremental': False},
            {'table': 'ROLE', 'prefix': 'role', 'incremental': False},
            {'table': 'Y2YLINK', 'prefix': 'y2ylink', 'incremental': False},
            {'table': 'UNITBUT4', 'prefix': 'unitbut4', 'incremental': False}
        ],
        [  # Thread 11
            {'table': 'CONTACTXREF', 'prefix': 'contactxref', 'incremental': False},
            {'table': 'CPR_23922_RENTROLL', 'prefix': 'cpr-23922-rentroll', 'incremental': False},
            {'table': 'PROPOWN', 'prefix': 'propown', 'incremental': False}
        ],
        [  # Thread 12
            {'table': 'ACHTRANS', 'prefix': 'achtrans', 'incremental': False},
            {'table': 'CHECKSCAN_SUBTENANT', 'prefix': 'checkscan-subtenant', 'incremental': False},
            {'table': 'CHECKSCAN_TENANT', 'prefix': 'checkscan-tenant', 'incremental': False},
            {'table': 'CMPI_ARUDETAIL', 'prefix': 'cmpi-arudetail', 'incremental': False},
        ],
        [  # Thread 13
            {'table': 'CRCDTRANS', 'prefix': 'crcdtrans', 'incremental': False},
            {'table': 'CRCDTRANSHISTORY', 'prefix': 'crcdtranshistory', 'incremental': False},
            {'table': 'ACCTTREEDETAILXREF', 'prefix': 'accttreedetailxref', 'incremental': False},
        ],
        [  # Thread 14
            {'table': 'CMPI_PAYMENTALLOCATION', 'prefix': 'cmpi-paymentallocation', 'incremental': False},
            {'table': 'CHECKSCAN_DETAIL', 'prefix': 'checkscan-detail', 'incremental': False},
            {'table': 'CHECKSCAN_HEADER', 'prefix': 'checkscan-header', 'incremental': False},
            {'table': 'ACCTTREETOTALXREF', 'prefix': 'accttreetotalxref', 'incremental': False}
        ],
        [  # Thread 15
            {'table': 'GLTOTAL', 'prefix': 'gltotal', 'incremental': False},
        ]
    ]

    for thread_index, table_group in enumerate(table_threads):
        thread_start = DummyOperator(task_id=f"start_load_{thread_index + 1}", dag=dag)
        thread_end = DummyOperator(task_id=f"end_load_{thread_index + 1}", dag=dag)

        all_start_dummies.append(thread_start)
        all_end_dummies.append(thread_end)

        previous_task = thread_start

        for cfg in table_group:
            if cfg['table'] in ("TRANS", "CAMRULE", "GLDETAIL", "GLTOTAL", "TENANTAGING", "CAMCHARG", "PERSON", "PROSPECT", "DETAIL", "CHECKSCAN_CHARGES"):
                glue_task, sp_task = othertablegluesp(cfg['table'])
            else:
                glue_task_id = f"glue_{cfg['prefix']}"
                sp_task_id = f"sp_{cfg['prefix']}"

                glue_task = PythonOperator(
                    task_id=glue_task_id,
                    python_callable=run_glue_job_generic,
                    retries=1,
                    op_kwargs={
                        'table_name': cfg['table'],
                        'job_prefix': cfg['prefix'],
                        'incremental': cfg['incremental']
                    },
                    provide_context=True,
                    dag=dag
                )

                sp_task = PythonOperator(
                    task_id=sp_task_id,
                    python_callable=run_snowflake_sp_generic,
                    retries=1,
                    op_kwargs={
                        'table_name': cfg['table'],
                        'incremental': cfg['incremental']
                    },
                    provide_context=True,
                    dag=dag
                )

            previous_task >> glue_task >> sp_task
            previous_task = sp_task

        previous_task >> thread_end

    for thread_start in all_start_dummies:
        start_load_initial >> thread_start
    for thread_end in all_end_dummies:
        thread_end >> end_load_initial

    return start_load_initial, end_load_initial
# ---------------------------------
# Property Tenant History Gate
# ---------------------------------


propertytenanthistory_gate = BranchPythonOperator(
    task_id="propertytenanthistory_gate",
    python_callable=lambda: check_flag(
        "trigger_propertytenanthistory",
        "trigger_propertytenanthistory_dag",
        "skip_propertytenanthistory"
    ),
    dag=dag
)

skip_propertytenanthistory = DummyOperator(
    task_id="skip_propertytenanthistory",
    dag=dag
)

trigger_propertytenanthistory_dag = TriggerDagRunOperator(
    task_id="trigger_propertytenanthistory_dag",
    trigger_dag_id="edw-adhoc-propertytenanthistory",
    wait_for_completion=False,
    dag=dag
)


# ---------------------------------
# Initial Tasks
# ---------------------------------

load_initial_config = PythonOperator(
    task_id='load_initial_config',
    python_callable=load_initial_config,
    retries=1,
    provide_context=True,
    dag=dag
)

email_trigger = PythonOperator(
    task_id='email_trigger',
    python_callable=email_trigger,
    retries=1,
    provide_context=True,
    dag=dag
)

start_load = DummyOperator(task_id="start_load", dag=dag)
end_load = DummyOperator(
    task_id="end_load",
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag
)

# ---------------------------------
# Create Table Load Chains
# ---------------------------------

start_load_initial, end_load_initial = create_glue_sp_task_chain(dag)

# ---------------------------------
# DAG Flow
# ---------------------------------

start_load >> load_initial_config >> start_load_initial
end_load_initial >> email_trigger >> propertytenanthistory_gate

# Property Tenant History Branch
propertytenanthistory_gate >> trigger_propertytenanthistory_dag
propertytenanthistory_gate >> skip_propertytenanthistory

# End
trigger_propertytenanthistory_dag >> end_load
skip_propertytenanthistory >> end_load
