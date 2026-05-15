import boto3
import json
import logging
import traceback
from datetime import datetime, date, timedelta
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from custom.common.batch import new_batch
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from custom.operator.dbt.DBTOperator import DBTOperator
import pendulum

# QUICKBASE_TABLES_CONFIG = {
#     "LOAD_TYPE": "INCREMENTAL",
#     "DELIVERY_PORTAL": "",
#     "VENDOR_MANAGEMENT" : ""
# }

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": pendulum.datetime(2024, 11, 1, tz="America/Chicago"),
    "provide_context": True,
    "retries": 0,
}

# Dag will run weekly on Wednesday & Friday at 12:00 AM.
dag = DAG(
    "agile_reporting_workflow",
    default_args=default_args,
    catchup=False,
    schedule_interval="0 5 * * 3,5",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=240),
    on_failure_callback=email_alert,
)


# Fetch last run date for jira incremental run.
def fetch_last_run_date(**kwargs):
    agile_jira_last_updated = Variable.get("agile_jira_last_updated",
                                           default_var=None)
    kwargs["ti"].xcom_push(key="jira_last_run_date",
                           value=agile_jira_last_updated)
    return agile_jira_last_updated


# Fetch QuickBase configs
def fetch_quickbase_config(**kwargs):
    QUICKBASE_TABLES_CONFIG = Variable.get("QUICKBASE_TABLES_CONFIG",
                                           default_var=None)
    kwargs["ti"].xcom_push(key="QUICKBASE_TABLES_CONFIG",
                           value=QUICKBASE_TABLES_CONFIG)
    return QUICKBASE_TABLES_CONFIG


# Update last run date for next run.
def update_last_run_date(**kwargs):
    task_instance = kwargs["task_instance"]
    last_run_ts = task_instance.xcom_pull(key="last_run_ts")
    # Update the Incremental load date in the Airflow Variable
    Variable.set("agile_jira_last_updated", last_run_ts)


# Update QuickBase config with new timestamps after successful run
def update_quickbase_config(**kwargs):
    # Get batch timestamp from XCom (created in start_batch)
    task_instance = kwargs["task_instance"]
    batch_timestamp = task_instance.xcom_pull(key="quickbase_batch_timestamp")

    if not batch_timestamp:
        logging.warning("quickbase_batch_timestamp not found in XCom, using current timestamp")
        batch_timestamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

    # Create config with updated values
    config = {
        "LOAD_TYPE": "INCREMENTAL",
        "DELIVERY_PORTAL": batch_timestamp,
        "VENDOR_MANAGEMENT": batch_timestamp
    }

    # Update the Variable with the new config
    Variable.set("QUICKBASE_TABLES_CONFIG", json.dumps(config))
    logging.info(f"Updated QUICKBASE_TABLES_CONFIG: {config}")


# Get Snowflake Cred.
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')

    logging.info("Getting env info")
    env_value = Variable.get("env")

    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    account = ssm_params.get('/users/snowflake/account')
    user = ssm_params.get('/users/snowflake/account/user')
    env_var = {
        "env": env_value,
        "snf_account": account,
        "snf_user": user
    }

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    # env_var["warehouse"] = "AWS_WH"
    env_var["schema"] = "AGILE_REPORTING"
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'

    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"

    # Snowflake Stage and File Format
    stage_location = f"@{env_value.upper()}_RZ.AGILE_REPORTING.AGILE_STAGE"
    file_format_name = f"{env_value.upper()}_RZ.AGILE_REPORTING.AGILE_JSON"

    env_var['stage_location'] = stage_location
    env_var['file_format_name'] = file_format_name

    return env_var


# Set Snowflake Connection
def set_connection_to_snowflake(sf_secret):
    params = {
        "snowflake_user": sf_secret["snf_user"],
        "account": sf_secret["snf_account"],
        "warehouse": sf_secret["warehouse"],
        "database": sf_secret["database"],
        "schema": sf_secret["schema"],
        "snowflake_role": sf_secret["role"],
    }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


# Handle Error
def handle_error(context):
    # sf_secret = get_snowflake_info()
    env_value = Variable.get("env")
    execution_date = context["execution_date"].strftime("%Y-%m-%d")
    exception = context.get("exception")
    ti = context["task_instance"]
    logging.info(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    try:
        error_json_object = json.dumps(
            "".join(
                traceback.format_exception(
                    etype=type(exception), value=exception,
                    tb=exception.__traceback__
                )
            ).strip()
        )
        logging.info(error_json_object)
        file_name = (
            f"agile_reporting/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json"
        )
        s3 = boto3.resource("s3", region_name="us-east-1")
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env_value + '-invh', file_name)

        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


# Create batch id.
def start_batch(**kwargs):
    current_time = details()[0]
    end_date = current_time
    update_last_run_date = end_date.replace(hour=0, minute=0, second=0, microsecond=0).strftime("%Y/%m/%d %H:%M")
    task_instance = kwargs["task_instance"]
    start_date = task_instance.xcom_pull(key="jira_last_run_date")
    parsed_date = datetime.strptime(start_date, "%Y/%m/%d %H:%M")

    # Format timestamps in YYYY-MM-DD HH:MM:SS format
    start_date_str = parsed_date.strftime("%Y-%m-%d %H:%M:%S")
    end_date_str = end_date.strftime("%Y-%m-%d %H:%M:%S")
    batch = new_batch("AgileReporting", start_date_str, end_date_str, 1)
    kwargs["ti"].xcom_push(key="AgileReporting", value=batch.get("batch_id"))
    kwargs["ti"].xcom_push(key="last_run_ts", value=update_last_run_date)

    quickbase_timestamp = end_date.strftime("%Y-%m-%dT%H:%M:%SZ")
    kwargs["ti"].xcom_push(key="quickbase_batch_timestamp", value=quickbase_timestamp)


# Load Jira Issue Data from S3 to Snowflake
def load_jira_issue_to_snowflake(**kwargs):
    partition_folder = details()[1]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info("Starting loading Jira Issue from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']
    task_id = "load_jira_issue_to_snowflake"
    s = snowflake_audit()
    s.start_audit(cursor, "JIRA_ISSUE",
                  snf_schema, dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.JIRA_ISSUE
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM {stage_location}/jira/jira_issue/{partition_folder}/)
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Jira Sprint from S3 to Snowflake
def load_jira_sprint_to_snowflake(**kwargs):
    partition_folder = details()[1]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info("Starting loading Jira Sprint from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_jira_sprint_to_snowflake"
    s = snowflake_audit()
    s.start_audit(cursor, "JIRA_SPRINT",
                  snf_schema, dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.JIRA_SPRINT
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM {stage_location}/jira/jira_sprint/{partition_folder}/ )
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Jira Sprint from S3 to Snowflake
def load_jira_sprint_details_to_snowflake(**kwargs):
    partition_folder = details()[1]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info("Starting loading Jira Sprint from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_jira_sprint_details_to_snowflake"
    s = snowflake_audit()
    s.start_audit(cursor, "JIRA_SPRINT_DETAILS",
                  snf_schema, dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.JIRA_SPRINT_DETAILS
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM {stage_location}/jira/jira_sprint_details/{partition_folder}/ )
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Jira Issue History from S3 to Snowflake
def load_jira_issue_history_to_snowflake(**kwargs):
    partition_folder = details()[1]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info("Starting loading Jira Issue History from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_jira_issue_history_to_snowflake"
    s = snowflake_audit()
    s.start_audit(
        cursor, "JIRA_ISSUE_HISTORY", snf_schema, dag.dag_id, task_id
    )

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.JIRA_ISSUE_HISTORY
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM {stage_location}/jira/jira_issue_history/{partition_folder}/)
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Jira Fix Version from S3 to Snowflake
def load_jira_fix_version_to_snowflake(**kwargs):
    partition_folder = details()[1]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info("Starting loading Jira Fix Version from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_jira_fix_version_to_snowflake"
    s = snowflake_audit()
    s.start_audit(cursor, "JIRA_FIX_VERSION",
                  snf_schema, dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.JIRA_FIX_VERSION
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM {stage_location}/jira/jira_fix_version/{partition_folder}/)
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Jira Board Data from S3 to Snowflake
def load_jira_board_to_snowflake(**kwargs):
    partition_folder = details()[1]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info("Starting loading Jira Board Data from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_jira_board_to_snowflake"
    s = snowflake_audit()
    s.start_audit(cursor, "JIRA_BOARD",
                  snf_schema, dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.JIRA_BOARD
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM {stage_location}/jira/jira_board/{partition_folder}/)
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Jira Project Data from S3 to Snowflake
def load_jira_project_to_snowflake(**kwargs):
    partition_folder = details()[1]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info("Starting loading Jira Project Data from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_jira_project_to_snowflake"
    s = snowflake_audit()
    s.start_audit(cursor, "JIRA_PROJECT",
                  snf_schema, dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.JIRA_PROJECT
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM {stage_location}/jira/jira_project/{partition_folder}/)
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Jira Release Data from S3 to Snowflake
def load_jira_release_to_snowflake(**kwargs):
    partition_folder = details()[1]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info("Starting loading Jira Release Data from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_jira_release_to_snowflake"
    s = snowflake_audit()
    s.start_audit(cursor, "JIRA_RELEASE",
                  snf_schema, dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.JIRA_RELEASE
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM
            {stage_location}/jira/jira_release/{partition_folder}/  )
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Quickbase Sprint Report Data to Snowflake
def load_quickbase_sprint_report_to_snowflake(**kwargs):
    run_date = details()[2]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info(
        "Starting loading QuickBase Sprint Report Data from S3 to Snowflake")
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_quickbase_sprint_report_to_snowflake"
    s = snowflake_audit()
    s.start_audit(cursor, "QB_SPRINT_REPORT",
                  snf_schema, dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.QB_SPRINT_REPORT
        FROM (
            SELECT '{agile_batch_id}' ,current_timestamp, *
            FROM
            {stage_location}/quickbase/qb_sprint_report/run_date={run_date}/)
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Quickbase Team Overview Report Data to Snowflake
def load_quickbase_team_overview_report_to_snowflake(**kwargs):
    run_date = details()[2]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info(
        "Starting loading QB Team Report Data from S3 to Snowflake"
    )
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_quickbase_team_overview_report_to_snowflake"
    s = snowflake_audit()
    s.start_audit(
        cursor, "QB_TEAM_OVERVIEW_REPORT", snf_schema,
        dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.QB_TEAM_OVERVIEW_REPORT
        FROM (
        SELECT '{agile_batch_id}' ,current_timestamp, *
        FROM {stage_location}/quickbase/qb_team_report/run_date={run_date}/)
        FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Quickbase Delivery Portal Table Data to Snowflake
def load_quickbase_delivery_portal_table_to_snowflake(**kwargs):
    run_date = details()[2]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info(
        "Starting loading QB Delivery Portal Data from S3 to Snowflake"
    )
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_quickbase_delivery_portal_table_to_snowflake"
    s = snowflake_audit()
    s.start_audit(
        cursor, "QB_DELIVERY_PORTAL_POSITIONS", snf_schema,
        dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.QB_DELIVERY_PORTAL_POSITIONS
        FROM (
        SELECT '{agile_batch_id}' ,current_timestamp, *
        FROM {stage_location}/quickbase/qb_delivery_portal_position_data/run_date={run_date}/)
        FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


# Load Quickbase Vendor Management Table Data to Snowflake
def load_quickbase_vendor_management_table_to_snowflake(**kwargs):
    run_date = details()[2]
    task_instance = kwargs["task_instance"]
    agile_batch_id = task_instance.xcom_pull(key="AgileReporting")
    logging.info(
        "Starting loading QB Vendor Management Data from S3 to Snowflake"
    )
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    stage_location = sf_secret['stage_location']
    file_format_name = sf_secret['file_format_name']

    task_id = "load_quickbase_vendor_management_table_to_snowflake"
    s = snowflake_audit()
    s.start_audit(
        cursor, "QB_VENDOR_MANAGEMENT_VENDORS", snf_schema,
        dag.dag_id, task_id)

    sql_query = f"""
        COPY INTO {snf_db}.{snf_schema}.QB_VENDOR_MANAGEMENT_VENDORS
        FROM (
        SELECT '{agile_batch_id}' ,current_timestamp, *
        FROM {stage_location}/quickbase/qb_vendor_management_data/run_date={run_date}/)
        FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


def details():
    # Main
    current_time = datetime.now()

    # Get Jira Load Type
    jira_load_type = Variable.get("agile_jira_load_type", default_var=None)

    # Based on load type create partition folder
    run_date = date.today().strftime("%Y-%m-%d")
    if jira_load_type == "HISTORICAL":
        partition_folder = f"run_date={run_date}"
    else:
        partition_folder = f"data_updated_after={run_date}"

    return current_time, partition_folder, run_date, jira_load_type


jira_last_run_date = PythonOperator(
    task_id="jira_last_run_date",
    python_callable=fetch_last_run_date,
    dag=dag,
    on_failure_callback=handle_error,
)

update_jira_run_date = PythonOperator(
    task_id="update_jira_run_date",
    python_callable=update_last_run_date,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error,
)

update_quickbase_config_task = PythonOperator(
    task_id="update_quickbase_config",
    python_callable=update_quickbase_config,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error,
)

jira_glue_job_task = GlueJobOperator(
    task_id="jira_glue_job_task",
    job_name=f"agile-jira-ingestion-{Variable.get('env')}-invh",
    dag=dag,
    retries=2,
    script_args={
        "--DAG_ID": dag.dag_id,
        "--TASK_ID": "jira_glue_job_task",
        "--agile_jira_last_updated": (
            "{{ ti.xcom_pull(task_ids='jira_last_run_date') }}"
        ),
        "--LOAD_TYPE": "{}".format(details()[3]),
    },
)

fetch_quickbase_config_task = PythonOperator(
    task_id="fetch_quickbase_config",
    python_callable=fetch_quickbase_config,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

quickbase_glue_job_task = GlueJobOperator(
    task_id="quickbase_glue_job_task",
    job_name=f"agile-quickbase-ingestion-{Variable.get('env')}-invh",
    dag=dag,
    script_args={
        "--DAG_ID": dag.dag_id,
        "--TASK_ID": "quickbase_glue_job_task",
        "--QUICKBASE_TABLES_CONFIG": (
            "{{ ti.xcom_pull(task_ids='fetch_quickbase_config') }}"
        ),
    },
)

start_batch = PythonOperator(
    task_id="start_batch",
    python_callable=start_batch,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error,
)

load_jira_issue_to_snowflake = PythonOperator(
    task_id="load_jira_issue_to_snowflake",
    python_callable=load_jira_issue_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_jira_board_to_snowflake = PythonOperator(
    task_id="load_jira_board_to_snowflake",
    python_callable=load_jira_board_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_jira_release_to_snowflake = PythonOperator(
    task_id="load_jira_release_to_snowflake",
    python_callable=load_jira_release_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_jira_sprint_to_snowflake = PythonOperator(
    task_id="load_jira_sprint_to_snowflake",
    python_callable=load_jira_sprint_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_jira_sprint_details_to_snowflake = PythonOperator(
    task_id="load_jira_sprint_details_to_snowflake",
    python_callable=load_jira_sprint_details_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_jira_issue_history_to_snowflake = PythonOperator(
    task_id="load_jira_issue_history_to_snowflake",
    python_callable=load_jira_issue_history_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_jira_fix_version_to_snowflake = PythonOperator(
    task_id="load_jira_fix_version_to_snowflake",
    python_callable=load_jira_fix_version_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_jira_project_to_snowflake = PythonOperator(
    task_id="load_jira_project_to_snowflake",
    python_callable=load_jira_project_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_quickbase_sprint_report_to_snowflake = PythonOperator(
    task_id="load_quickbase_sprint_report_to_snowflake",
    python_callable=load_quickbase_sprint_report_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_quickbase_team_overview_report_to_snowflake = PythonOperator(
    task_id="load_quickbase_team_overview_report_to_snowflake",
    python_callable=load_quickbase_team_overview_report_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_quickbase_delivery_portal_table_to_snowflake = PythonOperator(
    task_id="load_quickbase_delivery_portal_table_to_snowflake",
    python_callable=load_quickbase_delivery_portal_table_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

load_quickbase_vendor_management_table_to_snowflake = PythonOperator(
    task_id="load_quickbase_vendor_management_table_to_snowflake",
    python_callable=load_quickbase_vendor_management_table_to_snowflake,
    dag=dag,
    provide_context=True,
    on_failure_callback=handle_error,
)

dbt_job_task = DBTOperator(
    task_id="trigger_dbt_job",
    job_name=f"agile_reporting_job-{Variable.get('env')}-invh",
    steps_override=[
        """dbt run --select tag:agile_reporting --vars '{"agile_batch_id": "{{ ti.xcom_pull(key="AgileReporting")}}"}'
        """
    ],
    dag=dag,
    on_failure_callback=handle_error,
    timeout=1800,
)

start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)


start >> [jira_last_run_date, fetch_quickbase_config_task] >> start_batch
start_batch >> [jira_glue_job_task, quickbase_glue_job_task]
(
    jira_glue_job_task >> [
        load_jira_issue_to_snowflake,
        load_jira_board_to_snowflake,
        load_jira_release_to_snowflake,
        load_jira_sprint_to_snowflake,
        load_jira_sprint_details_to_snowflake,
        load_jira_issue_history_to_snowflake,
        load_jira_fix_version_to_snowflake,
        load_jira_project_to_snowflake,

    ] >> dbt_job_task
)
(
    quickbase_glue_job_task >> [
        load_quickbase_sprint_report_to_snowflake,
        load_quickbase_team_overview_report_to_snowflake,
        load_quickbase_delivery_portal_table_to_snowflake,
        load_quickbase_vendor_management_table_to_snowflake
    ] >> dbt_job_task
)
dbt_job_task >> [update_jira_run_date, update_quickbase_config_task] >> end
