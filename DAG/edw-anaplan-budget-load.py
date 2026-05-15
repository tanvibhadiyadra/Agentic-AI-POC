import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_audit import snowflake_audit
from datetime import timedelta, datetime
import pendulum
from airflow.models import Variable
import requests
import base64
import concurrent.futures
from botocore.exceptions import ClientError
import time
from airflow.exceptions import AirflowException
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.configuration import conf
from pytz import timezone
from custom.common.batch import new_batch
from custom.operator.dbt.DBTOperator import DBTOperator
import json


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
    'retry_delay': timedelta(minutes=2),
    'retry_on_timeout': True
}

dag = DAG(
    'edw-anaplan-budget-load',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=20,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


# get boto3 client for required service
def get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


# get decrypt value of mentioned parameter store
def get_ssm_value(name):
    client = get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
    return value


def _get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def send_mail(Subject, body, **kwargs):
    msg = MIMEMultipart('alternative')
    obj = _get_smtp_obj()
    mime_body = MIMEText(body, 'html')
    msg.attach(mime_body)
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    ALERT_TO = kwargs['task_instance'].xcom_pull(key='email_recipients')
    # Ensure ALERT_TO is a list (handles both single and multiple emails)
    if isinstance(ALERT_TO, str):
        ALERT_TO = [email.strip() for email in ALERT_TO.split(',')]

    ALERT_TO = kwargs['task_instance'].xcom_pull(key='email_recipients')
    logging.info(f"sending mail to {ALERT_TO}")
    msg['Subject'] = Subject
    msg['From'] = smtp_from
    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


def anaplan_auth_token(anaplan_username, anaplan_password):
    """
    Authenticates with the Anaplan API and retrieves an authentication token.

    Args:
        anaplan_username (str): The username for Anaplan authentication.
        anaplan_password (str): The password for Anaplan authentication.

    Returns:
        str: The authentication token if the request is successful.

    Raises:
        Exception: If authentication fails.
    """
    authenticate_url = 'https://auth.anaplan.com/token/authenticate'
    auth_headers = {
        'Authorization': 'Basic ' + base64.b64encode(f'{anaplan_username}:{anaplan_password}'.encode('utf-8')).decode('utf-8')
    }
    try:
        auth_response = requests.post(authenticate_url, headers=auth_headers)
        if auth_response.status_code == 201:
            auth_token = auth_response.json()['tokenInfo']['tokenValue']
            logging.info('-----token------')
            logging.info(auth_token)
        return auth_token
    except Exception as e:
        logging.info('------authenticate-error------')
        logging.error(e)
        raise e


def get_snowflake_values(env):
    snowflake_config = {
        'dev': {'database': 'DEV_RZ'},
        'qa': {'database': 'QA_RZ'},
        'prod': {'database': 'PROD_RZ'}
    }[env.lower()]
    database_name = snowflake_config['database']

    snf_database = database_name
    snf_schema = 'ANAPLAN'
    snf_stg_schema = 'YARDI_STAGING'
    return snf_database, snf_schema, snf_stg_schema


def get_snowflake_cursor(env):
    ssm_client = aws_utility.create_client('ssm')

    # Snowflake configuration based on the environment
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

    if env.upper() in ["DEV", "QA"]:
        snf_warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        snf_warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'
    snf_role = f"SVC_{env.upper()}_ETL_ROLE"

    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': snf_warehouse,
              'database': snf_database,
              'schema': snf_schema,
              'snowflake_role': snf_role
              }

    # Create and return the cursor
    cursor = SnowflakeCursor(params)
    return cursor


def trigger_export(export_id, **kwargs):
    """
    Triggers an Anaplan export action.

    Args:
        export_id (str): The ID of the export action to be triggered.
        kwargs: Contains the Airflow context, used to retrieve task instance and XCom variables.

    Retrieves:
        - anaplan_username & anaplan_password: Credentials for API authentication.
        - model_id: The Anaplan model ID from XCom.
        - workspace_id: The Anaplan workspace ID from XCom.

    Returns:
        str: The task ID if the export is successfully triggered, otherwise None.
    """
    auth_token = anaplan_auth_token(kwargs['task_instance'].xcom_pull(key='anaplan_username'), kwargs['task_instance'].xcom_pull(key='anaplan_password'))
    model_id = kwargs['task_instance'].xcom_pull(key='model_id')
    workspace_id = kwargs['task_instance'].xcom_pull(key='workspace_id')

    EXPORT_TASK_URL = f"https://api.anaplan.com/2/0/workspaces/{workspace_id}//models/{model_id}/exports/{export_id}/tasks"

    headers = {"authorization": f"AnaplanAuthToken {auth_token}", "Content-Type": "application/json"}
    payload = {
        "localeName": "en_US"
    }
    response = requests.post(EXPORT_TASK_URL, headers=headers, json=payload)

    if response.status_code == 200:
        task_id = response.json()["task"]["taskId"]
        logging.info(f"[✔] Export Triggered! Task ID: {task_id}")
        return task_id
    else:
        logging.error(f"[✖] Failed to Trigger Export: {response.text}")
        raise AirflowException("Unable to trigger the export action for this model")


def check_export_status(EXPORT_ID, task_id, **kwargs):
    """
    Checks the status of an Anaplan export task by polling the API.

    Args:
        EXPORT_ID (str): The ID of the export action.
        task_id (str): The ID of the specific task related to the export.
        kwargs: Contains the Airflow context, used to retrieve task instance and XCom variables.

    Retrieves:
        - model_id: The Anaplan model ID from XCom.
        - workspace_id: The Anaplan workspace ID from XCom.
        - anaplan_username & anaplan_password: Credentials for API authentication.

    Polls the API every 5 seconds until the task reaches a terminal state.
    """

    # Retrieve model and workspace IDs from XCom
    MODEL_ID = kwargs['task_instance'].xcom_pull(key='model_id')
    workspace_id = kwargs['task_instance'].xcom_pull(key='workspace_id')

    url = f"https://api.anaplan.com/2/0/workspaces/{workspace_id}/models/{MODEL_ID}/exports/{EXPORT_ID}/tasks/{task_id}"
    while True:
        try:
            auth_token = anaplan_auth_token(kwargs['task_instance'].xcom_pull(key='anaplan_username'), kwargs['task_instance'].xcom_pull(key='anaplan_password'))
            headers = {"authorization": f"AnaplanAuthToken {auth_token}", "Content-Type": "application/json"}
            response = requests.get(url, headers=headers)
            data = response.json()

            logging.info(EXPORT_ID)
            logging.info(task_id)
            logging.info(data.get("task", {}).get("taskState"))
            task_state = data.get("task", {}).get("taskState")
            logging.info(f"Current Task State: {task_state}")

            if task_state in ["COMPLETE", "CANCELLED"]:
                logging.info("Task has reached a terminal state. Stopping polling.")
                return task_state

            # Wait for 5 seconds before the next check
            time.sleep(5)
        except requests.exceptions.RequestException as e:
            logging.info(f"Error while making API request: {e}")
            break


def get_file_id(export_id, **kwargs):
    logging.info(f"export id provided to fetch file id is {export_id}")
    file_id = export_id
    return file_id


def change_switch_for_download():
    logging.info("This piece is not automated as of now")


def get_snowflake_info():
    logging.info('Getting env info')
    env_value = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    snf_acc_value = ssm_params.get('/users/snowflake/account')
    snf_user_value = ssm_params.get('/users/snowflake/account/user')

    env_var = {'env': env_value,
               'snf_account': snf_acc_value,
               'snf_user': snf_user_value}

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"

    env_var['schema'] = 'ANAPLAN'
    if env_value == 'qa':
        env_var['database'] = 'QA_RZ'
    elif env_value == 'prod':
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'

    return env_var


def wait_for_glue_job_completion(glue_client, job_name, job_run_id):
    """
    Polls AWS Glue to check the status of a job until it completes.

    Args:
        glue_client: A Boto3 AWS Glue client.
        job_name (str): The name of the Glue job.
        job_run_id (str): The unique run ID of the Glue job.

    Returns:
        str: The final status of the Glue job (SUCCEEDED, FAILED, or STOPPED).

    This function continuously polls the Glue job status at intervals of 30 seconds
    until the job completes or encounters an error.
    """
    while True:
        try:
            # Fetch the current status of the Glue job run
            response = glue_client.get_job_run(JobName=job_name, RunId=job_run_id)
            state = response['JobRun']['JobRunState']
            logging.info(f"Glue job {job_run_id} current state: {state}")

            if state in ["SUCCEEDED", "FAILED", "STOPPED"]:
                logging.info(f"Glue job {job_run_id} finished with status: {state}")
                return state
            time.sleep(30)  # Wait for 30 seconds before polling again

        except ClientError as e:
            logging.error(f"Error fetching Glue job status: {e}")
            raise


def run_multiple_glue_jobs_for_download(export_json, **kwargs):
    env_value = Variable.get("env").lower()
    gluejobname = f'anaplan-to-s3-download-{env_value}-invh'
    username = kwargs['task_instance'].xcom_pull(key='anaplan_username')
    password = kwargs['task_instance'].xcom_pull(key='anaplan_password')
    workspace_id = kwargs['task_instance'].xcom_pull(key='workspace_id')
    model_id = kwargs['task_instance'].xcom_pull(key='model_id')
    budget_year = kwargs['task_instance'].xcom_pull(key='budget_year')
    staging_files_s3_path = kwargs['task_instance'].xcom_pull(key='staging_files_s3_path')

    export_id_list = list(export_json.values())
    job_run_ids = []

    def download_files_to_s3(export_id):
        task_id = trigger_export(export_id, **kwargs)
        status = check_export_status(export_id, task_id, **kwargs)
        file_name = next((key for key, value in export_json.items() if value == export_id), None)
        budget_type = kwargs['task_instance'].xcom_pull(key='budget_type')

        arguments = {
            '--DAG_ID': kwargs['dag'].dag_id,
            '--TASK_ID': task_id,
            '--USERNAME': username,
            '--PASSWORD': password,
            '--WORKSPACE_ID': workspace_id,
            '--MODEL_ID': model_id,
            '--BUDGET_YEAR': budget_year,
            '--FILE_NAME': file_name,
            '--S3_PATH': f'{staging_files_s3_path}/{budget_year}/{budget_type}'
        }

        if status == "COMPLETE":
            file_id = get_file_id(export_id, **kwargs)
            arguments['--FILE_ID'] = file_id
        else:
            logging.info(f"Export action {export_id} not succeeded.")
            return None

        try:
            session = boto3.session.Session()
            glue_client = session.client('glue')
            job_run_response = glue_client.start_job_run(JobName=gluejobname, Arguments=arguments)
            job_run_id = job_run_response['JobRunId']
            logging.info(f"Started Glue job {gluejobname} with JobRunId {job_run_id}")

            # **Wait for Glue job to complete**
            wait_for_glue_job_completion(glue_client, gluejobname, job_run_id)

            return job_run_id

        except ClientError as e:
            raise Exception(f"Client error in run_glue_job: {e}")
        except Exception as e:
            raise Exception(f"Unexpected error in run_glue_job: {e}")

    with concurrent.futures.ThreadPoolExecutor() as executor:
        future_to_export = {executor.submit(download_files_to_s3, export_id): export_id for export_id in export_id_list}

        for future in concurrent.futures.as_completed(future_to_export):
            export_id = future_to_export[future]
            try:
                job_run_id = future.result()
                if job_run_id:
                    job_run_ids.append((export_id, job_run_id))
                    logging.info(f"Job for export ID {export_id} completed with JobRunId {job_run_id}")
                else:
                    logging.warning(f"Job for export ID {export_id} did not start due to failed export action.")
            except Exception as exc:
                logging.error(f"Job for export ID {export_id} failed: {exc}")
                raise


def execute_copy_commands(table_name, copy_command):
    """
    Executes a COPY command in Snowflake for a specific table.

    Args:
        table_name (str): The name of the table where data is being copied.
        copy_command (str): The SQL COPY command to execute.
    """

    # Retrieve Snowflake credentials
    sf_secret = get_snowflake_info()

    # Get a Snowflake cursor based on the environment variable
    cursor = get_snowflake_cursor(Variable.get("env").lower())

    try:
        # Start the audit log for tracking the COPY process
        s = snowflake_audit()
        s.start_audit(cursor, table_name, sf_secret['schema'], dag.dag_id, 'copy_data')

        # Execute the COPY command
        cursor.execute(copy_command)
        resultset = cursor.fetchall()

        # Log audit success and print the query result
        s.end_success_audit(resultset)
        logging.info(f"Query executed successfully for table '{table_name}': {resultset}")

    except Exception as e:
        # Log the error and update the audit with failure status
        logging.error(f"Error executing COPY command for table '{table_name}': {e}", exc_info=True)
        s.end_failure_audit(str(e))

        # Important: re-raise the exception so Airflow marks task as FAILED
        raise

    finally:
        # Ensure the cursor is closed properly to release resources
        if cursor:
            cursor.close()
        logging.info("Cursor closed, resources freed.")


def transfer_files_to_snowflake_staging(**kwargs):
    """
    Transfers files from S3 to Snowflake staging tables by calling
    appropriate COPY commands.
    - For prob_tree_output_calcs/property_export: validate headers and
      map columns dynamically.
    - For GL_MAPPING, PROPERTY_TENANCY_DETAILS, DISPOSITION_LIST_TP:
      just run static COPY queries.
    """

    ti = kwargs['task_instance']

    # Budget details
    budget_year = ti.xcom_pull(key='budget_year')
    budget_type = ti.xcom_pull(key='budget_type')
    batch_id = ti.xcom_pull(key='batch_id')

    # -------------------------
    # Dynamic COPY definitions
    # -------------------------
    file_table_map = {
        "prob_tree_output_calcs_ss": "PROB_TREE_OUTPUT_CALCS",
        "prob_tree_output_calcs_tp": "PROB_TREE_OUTPUT_CALCS",
        "property_export_ss": "PROPERT_EXPORT",
        "property_export_tp": "PROPERT_EXPORT",
    }

    # Get a Snowflake cursor based on the environment variable
    cur = get_snowflake_cursor(Variable.get("env").lower())

    for file_key, table_name in file_table_map.items():
        header_line = ti.xcom_pull(
            key=f"{file_key.removesuffix('_ss').removesuffix('_tp')}_lines"
        )
        if not header_line:
            raise ValueError(f"No headers found in XCom for {file_key}")

        s3_columns = [c.strip() for c in header_line.split(",")]
        s3_pos_map = {col.lower(): idx + 1 for idx, col in enumerate(s3_columns)}

        cur.execute(f"DESC TABLE {table_name}")
        snowflake_columns = [row[0] for row in cur.fetchall()]

        select_exprs = []
        target_columns = []

        for sf_col in snowflake_columns:
            sf_col_lower = sf_col.lower()
            if sf_col_lower in {"portfolio_type", "load_year", "budget_type", "batch_id"}:
                continue
            if sf_col_lower in s3_pos_map:
                pos = s3_pos_map[sf_col_lower]
                select_exprs.append(f"${pos}")
                target_columns.append(f'"{sf_col}"')
            else:
                select_exprs.append("NULL")
                target_columns.append(f'"{sf_col}"')

        source_flag = "SS" if file_key.endswith("_ss") else "TP"
        select_exprs += [
            f"'{source_flag}'",
            f"'{budget_year}'",
            f"'{budget_type}'",
            f"'{batch_id}'",
        ]
        target_columns += [
            '"PORTFOLIO_TYPE"',
            '"LOAD_YEAR"',
            '"BUDGET_TYPE"',
            '"BATCH_ID"',
        ]
        # Final COPY INTO query
        copy_query = f"""
        COPY INTO {table_name} ({", ".join(target_columns)})
        FROM (
            SELECT
            {", ".join(select_exprs)}
            FROM @ANAPLAN.ANAPLAN_STAGE_DNA/{budget_year}/{budget_type.replace(" ", "_")}/{file_key}
        )
        FILE_FORMAT = (FORMAT_NAME = 'ANAPLAN_DELIMITED_CSV')
        FORCE = TRUE
        """

        execute_copy_commands(table_name, copy_query)
        print(f"Executed dynamic COPY for {table_name} ({file_key}) — unmapped table cols set to NULL.")

    cur.close()

    # -------------------------
    # Static COPY definitions
    # -------------------------
    copy_gl_mapping = f"""
    COPY INTO GL_MAPPING
    FROM (
        SELECT
        $1, $3, '{budget_year}', '{budget_type}', '{batch_id}'
    FROM @ANAPLAN.ANAPLAN_STAGE_DNA/{budget_year}/{budget_type.replace(" ", "_")}/gl_mapping/
        )
    FILE_FORMAT = (FORMAT_NAME = 'ANAPLAN_DELIMITED_CSV')
    FORCE = TRUE
    """

    copy_property_tenancy = f"""
    COPY INTO PROPERTY_TENANCY_DETAILS
    FROM (
        SELECT
        $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
        '{budget_year}', '{budget_type}', '{batch_id}'
    FROM @ANAPLAN.ANAPLAN_STAGE_DNA/{budget_year}/{budget_type.replace(" ", "_")}/property_tenancy_details
        )
    FILE_FORMAT = (FORMAT_NAME = 'ANAPLAN_DELIMITED_CSV')
    FORCE = TRUE
    """

    copy_disposition_list = f"""
    COPY INTO DISPOSITION_LIST_TP
    FROM (
        SELECT
        $1, $2, $3, $4, $5, $6,
        '{budget_year}', '{budget_type}', '{batch_id}'
    FROM @ANAPLAN.ANAPLAN_STAGE_DNA/{budget_year}/{budget_type.replace(" ", "_")}/disposition_list_tp
        )
    FILE_FORMAT = (FORMAT_NAME = 'ANAPLAN_DELIMITED_CSV')
    FORCE = TRUE
    """

    static_commands = [
        ("GL_MAPPING", copy_gl_mapping),
        ("PROPERTY_TENANCY_DETAILS", copy_property_tenancy),
        ("DISPOSITION_LIST_TP", copy_disposition_list),
    ]

    for table_name, query in static_commands:
        execute_copy_commands(table_name, query)
        print(f"✅ Executed static COPY for {table_name}")


def apply_transformations(**kwargs):
    """
    Executes all DBT models under a single tag within a single DBTOperator task.

    Args:
        dag (DAG): The DAG to which the DBT task will be added.

    Returns:
        DBTOperator: A single DBTOperator task that triggers all models.
    """
    env = Variable.get("env")  # Fetch environment variable once

    # Define the single DBT tag that contains all models
    dbt_model_tag = "edw_anaplan"

    LOAD_YEAR = kwargs['task_instance'].xcom_pull(key='budget_year')
    BUDGET_TYPE = kwargs['task_instance'].xcom_pull(key='budget_type')
    EDW_ANAPLAN_BATCH_ID = kwargs['task_instance'].xcom_pull(key='batch_id')

    # Ensure LOAD_YEAR is treated as an integer
    LOAD_YEAR = int(LOAD_YEAR)

    # Create the vars dictionary
    vars_dict = {
        "LOAD_YEAR": LOAD_YEAR,
        "BUDGET_TYPE": BUDGET_TYPE,
        "EDW_ANAPLAN_BATCH_ID": EDW_ANAPLAN_BATCH_ID
    }

    # Convert the dictionary to a JSON string with proper escaping
    vars_json = json.dumps(vars_dict)

    # Construct the dbt command
    dbt_command = f'dbt run --select tag:edw_anaplan --vars \'{vars_json}\''

    # Create a DBTOperator task
    dbt_task = DBTOperator(
        task_id=f'trigger_dbt_{dbt_model_tag}_job',
        job_name=f"edw-anaplan-job-{env}-invh",
        steps_override=[dbt_command],
        dag=dag,
        timeout=5400,
        check_interval=120
    )
    dbt_task.execute(kwargs)


def loading_to_edw():
    '''
    loading the data to edw
    '''


def download_ss_files(**kwargs):
    """
    Downloads SS (Same Store) files by retrieving export IDs from XCom and
    triggering multiple AWS Glue jobs for downloading. After downloading, it sends
    an email notification to switch to TP (Total Portfolio) mode.

    Args:
        **kwargs: Keyword arguments containing the task instance for XCom pull.

    Returns:
        None
    """
    logging.info("Downloading SS files now")
    env = Variable.get("env")

    # Retrieve export IDs from XCom using task_instance
    property_financial_export_id = kwargs['task_instance'].xcom_pull(key='property_financial_export_id')
    property_metrics_export_id = kwargs['task_instance'].xcom_pull(key='property_metrics_export_id')

    # Construct a dictionary mapping SS file types to their corresponding export IDs
    export_json = {
        "prob_tree_output_calcs_ss": property_metrics_export_id,
        "property_export_ss": property_financial_export_id
    }

    # Trigger multiple AWS Glue jobs for downloading the SS files
    run_multiple_glue_jobs_for_download(export_json, **kwargs)

    logging.info("email should be send Changing the switch to download TP files")
    budget_type = kwargs['task_instance'].xcom_pull(key='budget_type')
    Subject = f"Change the switches to download TP files for {budget_type} to download in ({env.upper()})"
    body = """\
                <html>
                <head></head>
                <body>
                <p>SS files are successfully downloaded , Now change the switches to TP mode<br>The loading of TP and other files will start in 10 min</p>
                <br>
                <p>Thanks</p>
                </body>
                </html>
                """
    send_mail(Subject, body, **kwargs)

    # Wait for 10 minutes before proceeding to TP file downloads
    time.sleep(600)


def download_tp_and_other_files(**kwargs):
    """
    Downloads TP and remaining files by retrieving export IDs from XCom and
    triggering multiple AWS Glue jobs for downloading.

    Args:
        **kwargs: Keyword arguments containing the task instance for XCom pull.

    Returns:
        None
    """
    logging.info("Downloading TP and remainig files now")

    # Retrieve export IDs from XCom using task_instance
    task_instance = kwargs['task_instance']

    property_financial_export_id = task_instance.xcom_pull(key='property_financial_export_id')
    property_metrics_export_id = task_instance.xcom_pull(key='property_metrics_export_id')
    gl_mapping_export_id = task_instance.xcom_pull(key='gl_mapping_export_id')
    disposition_list_export_id = task_instance.xcom_pull(key='disposition_list_export_id')
    property_tenancy_export_id = task_instance.xcom_pull(key='property_tenancy_export_id')

    # Construct a dictionary to map file types to their corresponding IDs
    export_json = {
        "prob_tree_output_calcs_tp": property_metrics_export_id,
        "property_export_tp": property_financial_export_id,
        "gl_mapping": gl_mapping_export_id,
        "disposition_list_tp": disposition_list_export_id,
        "property_tenancy_details": property_tenancy_export_id
    }

    # Trigger multiple AWS Glue jobs for downloading the files
    run_multiple_glue_jobs_for_download(export_json, **kwargs)
    logging.info("Completed downloading TP and remainig files to S3")


def loading_all_the_creds(**kwargs):
    anaplan_username = get_ssm_value('/edw/apps/anaplan/username')
    anaplan_password = get_ssm_value('/edw/apps/anaplan/password')
    staging_files_s3_path = f's3://datalake-data-and-analytics-{Variable.get("env").lower()}-invh/anaplan'

    budget_config = Variable.get("EDW_BUDGET_LOAD", deserialize_json=True)
    budget_type = budget_config["budget_load"]
    budget_year = budget_config["budget_year"]
    email_recipients = budget_config["email_recipients"]

    # Find the budget load matching the selected type
    budget_json = Variable.get("EDW_BUDGET_LOAD_VARIABLES", deserialize_json=True)
    budget_data = next((b for b in budget_json["budget_loads"] if b["budget_type"] == budget_type), None)

    if budget_data:
        workspace_id = budget_data["workspace_id"]
        model_id = budget_data["model_id"]
        property_financial_export_id = budget_data["exports"]["property_financial_export_id"]
        property_metrics_export_id = budget_data["exports"]["property_metrics_export_id"]
        gl_mapping_export_id = budget_data["exports"]["gl_mapping_export_id"]
        disposition_list_export_id = budget_data["exports"]["disposition_list_export_id"]
        property_tenancy_export_id = budget_data["exports"]["property_tenancy_export_id"]

        # logging values for debugging
        logging.info(f"Workspace ID: {workspace_id}")
        logging.info(f"Model ID: {model_id}")
        logging.info(f"Property Financial Export ID: {property_financial_export_id}")
        logging.info(f"Property Metrics Export ID: {property_metrics_export_id}")
        logging.info(f"GL Mapping Export ID: {gl_mapping_export_id}")
        logging.info(f"Disposition List Export ID: {disposition_list_export_id}")
        logging.info(f"Property Tenancy Export ID: {property_tenancy_export_id}")

    else:
        logging.info("The entered value in the airflow variable is wrong, so failing the dag")
        raise AirflowException("Intentionally failing the DAG at this point.")

    kwargs['ti'].xcom_push(key='property_financial_export_id', value=property_financial_export_id)
    kwargs['ti'].xcom_push(key='property_metrics_export_id', value=property_metrics_export_id)
    kwargs['ti'].xcom_push(key='gl_mapping_export_id', value=gl_mapping_export_id)
    kwargs['ti'].xcom_push(key='disposition_list_export_id', value=disposition_list_export_id)
    kwargs['ti'].xcom_push(key='property_tenancy_export_id', value=property_tenancy_export_id)
    kwargs['ti'].xcom_push(key='budget_type', value=budget_type)
    kwargs['ti'].xcom_push(key='budget_year', value=budget_year)
    kwargs['ti'].xcom_push(key='anaplan_username', value=anaplan_username)
    kwargs['ti'].xcom_push(key='anaplan_password', value=anaplan_password)
    kwargs['ti'].xcom_push(key='workspace_id', value=workspace_id)
    kwargs['ti'].xcom_push(key='model_id', value=model_id)
    kwargs['ti'].xcom_push(key='staging_files_s3_path', value=staging_files_s3_path)
    kwargs['ti'].xcom_push(key='email_recipients', value=email_recipients)


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    file_type = 'EDW_ANAPLAN_BUDGET'
    logging.info(file_type)
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, file_type)
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch(file_type, start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key='batch_id', value=batch.get('batch_id'))


def authenticate_anaplan(**kwargs):
    task_instance = kwargs['task_instance']

    USERNAME = task_instance.xcom_pull(key='anaplan_username')
    PASSWORD = task_instance.xcom_pull(key='anaplan_password')

    authenticate_url = 'https://auth.anaplan.com/token/authenticate'
    auth_headers = {
        'Authorization': 'Basic ' + base64.b64encode(f'{USERNAME}:{PASSWORD}'.encode('utf-8')).decode('utf-8')
    }
    try:
        auth_response = requests.post(authenticate_url, headers=auth_headers)
        if auth_response.status_code == 201:
            auth_token = auth_response.json().get('tokenInfo', {}).get('tokenValue')
            if auth_token:
                logging.info('-----token------')
                logging.info(auth_token)
                return auth_token
        logging.error("Authentication failed. No token received.")
        raise Exception("Failed to authenticate with Anaplan.")
    except Exception as e:
        logging.error('------authenticate-error------')
        logging.error(e)
        raise e


def download_headers(**kwargs):
    export_json = {
        "prob_tree_output_calcs": "property_metrics_export_id",
        "property_export": "property_financial_export_id"
    }
    for FILE_NAME, EXPORT_ID in export_json.items():
        logging.info(f"Downloading headers for {FILE_NAME} with Export ID: {EXPORT_ID}")
        FILE_ID = kwargs['task_instance'].xcom_pull(key=EXPORT_ID)
        WORKSPACE_ID = kwargs['task_instance'].xcom_pull(key='workspace_id')
        MODEL_ID = kwargs['task_instance'].xcom_pull(key='model_id')

        url = f"https://api.anaplan.com/2/0/workspaces/{WORKSPACE_ID}/models/{MODEL_ID}/files/{FILE_ID}/chunks/0"
        auth_token = authenticate_anaplan(**kwargs)

        # Headers
        headers = {
            "Authorization": f"AnaplanAuthToken {auth_token}",
            "Content-Type": "application/json"
        }
        try:
            response = requests.get(url, headers=headers)
            if response.status_code == 200:
                content = response.content.decode("utf-8").splitlines()

                # Pick header line(s) based on file type
                if "property_export" in FILE_NAME:
                    header_line = "".join(line.strip() for line in content[:2])
                else:
                    header_line = content[0]

                # Clean and split header
                columns = [col.strip("⏷-") for col in header_line.split(",")]

                # File-specific column name replacements
                replacements = {
                    "prob_tree_output_calcs": {0: "Property Code", 1: "Date"},
                    "property_export": {0: "property code", 1: "date"},
                }

                for key, mapping in replacements.items():
                    if FILE_NAME.startswith(key):   # <-- match tp/ss variations
                        for i, new_name in mapping.items():
                            if i < len(columns):
                                columns[i] = new_name
                        break

                content_lines = ",".join(columns)
                print(f"Downloaded headers for {FILE_NAME}: {content_lines}")
                kwargs['ti'].xcom_push(key=f'{FILE_NAME}_lines', value=content_lines)
            else:
                logging.error(f"Failed to download headers for {FILE_NAME}. Status code: {response.status_code}")
                raise Exception(f"Failed to download headers for {FILE_NAME}.")
        except requests.RequestException as e:
            logging.error(f"Error during page download: {e}")
            raise e


start_load = DummyOperator(
    task_id='start_load',
    dag=dag
)

end_load = DummyOperator(
    task_id='end_load',
    dag=dag
)

loading_all_the_creds = PythonOperator(
    task_id='loading_all_the_creds',
    python_callable=loading_all_the_creds,
    retries=1,
    provide_context=True,
    dag=dag
)

download_ss_files = PythonOperator(
    task_id='download_ss_files',
    python_callable=download_ss_files,
    retries=1,
    provide_context=True,
    dag=dag
)

change_switch_for_download = PythonOperator(
    task_id='change_switch_for_download',
    python_callable=change_switch_for_download,
    retries=1,
    provide_context=True,
    dag=dag
)

transfer_files_to_snowflake_staging = PythonOperator(
    task_id='transfer_files_to_snowflake_staging',
    python_callable=transfer_files_to_snowflake_staging,
    retries=1,
    provide_context=True,
    dag=dag
)

download_tp_and_other_files = PythonOperator(
    task_id='download_tp_and_other_files',
    python_callable=download_tp_and_other_files,
    retries=1,
    provide_context=True,
    dag=dag
)

download_headers = PythonOperator(
    task_id='download_headers',
    python_callable=download_headers,
    retries=1,
    provide_context=True,
    dag=dag
)

apply_transformations = PythonOperator(
    task_id='apply_transformations',
    python_callable=apply_transformations,
    retries=1,
    provide_context=True,
    dag=dag
)

loading_to_edw = PythonOperator(
    task_id='loading_to_edw',
    python_callable=loading_to_edw,
    retries=1,
    provide_context=True,
    dag=dag
)

start_batch = PythonOperator(
    task_id='start_batch',
    python_callable=start_batch,
    provide_context=True,
    dag=dag
)

start_load >> loading_all_the_creds >> change_switch_for_download
change_switch_for_download >> start_batch >> download_ss_files >> download_tp_and_other_files >> download_headers >> transfer_files_to_snowflake_staging
transfer_files_to_snowflake_staging >> apply_transformations >> loading_to_edw >> end_load
