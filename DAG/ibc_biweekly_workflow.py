from __future__ import annotations
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable
from airflow.utils.trigger_rule import TriggerRule
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.batch import new_batch
from custom.common.aws_utility import aws_utility
from custom.common.email_alert import email_alert
from custom.operator.dbt.DBTOperator import DBTOperator


import boto3
import logging
import paramiko
import traceback
from airflow.configuration import conf
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.base import MIMEBase
from email import encoders
import smtplib

# ---------------------------
# Config / Constants
# ---------------------------

BASELINE_DATE = pendulum.parse(
    Variable.get("ibc_dag_baseline_date", default_var="2026-01-23")
).date()
START_DATE = pendulum.parse(
    Variable.get(
        "ibc_dag_start_date",
        default_var="2026-01-22T00:00:00"
    )
).in_tz("America/Chicago")
CADENCE_DAYS = 14  # bi-weekly cadence
DAG_OWNER = "airflow"
DEFAULT_ARGS = {
    "owner": DAG_OWNER,
    "depends_on_past": False,
    'start_date': START_DATE,
    'provide_context': True,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Where temporary files will be written inside the worker
WORK_DIR = os.getenv("AIRFLOW_TMP_DIR", "/tmp/ibc_pipeline")
Path(WORK_DIR).mkdir(parents=True, exist_ok=True)
env = Variable.get("env")
# S3 details
S3_BUCKET_ARCHIVE = f"snowflake-ibc-data-and-analytics-{env}-invh"


def is_expected_cadence(execution_date: datetime):
    """Return True if execution_date aligns with BASELINE_DATE every CADENCE_DAYS."""
    # use date (no time) for day arithmetic
    exec_date = (execution_date + timedelta(days=1)).date()
    # exec_date = execution_date.date()
    days_since = (exec_date - BASELINE_DATE).days
    if not (days_since >= 0 and (days_since % CADENCE_DAYS) == 0):
        return "skip_run"
    return "compute_window_dates"


def compute_window_dates_fn(**context):
    """
    Compute the data window for the current run and branch accordingly.

    Window logic used in the original plan:
      window_start = execution_date - 19 days
      window_end   = execution_date - 6 days

    The BranchPythonOperator calls this function: if today is not a scheduled
    cadence day, it will return the skip branch task_id.

    The function pushes window_start/window_end into XCom for downstream tasks.
    """
    ctx = context['ti']
    logical_date: datetime = context["logical_date"]  # logical_date = execution date

    # Calculate window
    window_start_dt = (logical_date - timedelta(days=18)).date()
    window_end_dt = (logical_date - timedelta(days=5)).date()
    prev_summary_created_date = (logical_date - timedelta(days=13)).date()

    # For the audit file, we also pass previous_summary_end (previous window_end)
    prev_window_end = window_start_dt - timedelta(days=1)
    prev_window_start = prev_window_end - timedelta(days=13)

    payload = {
        "window_start": window_start_dt.isoformat(),
        "window_end": window_end_dt.isoformat(),
        "prev_window_end": prev_window_end.isoformat(),
        "execution_date": logical_date.isoformat(),
        "prev_summary_created_date": prev_summary_created_date.isoformat(),
        "prev_window_start": prev_window_start.isoformat()
    }

    ctx.xcom_push(key="ibc_window", value=payload)


def handle_error(context):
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
            f"ibc/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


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
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'FINANCIAL_ANALYSIS'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_CZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_CZ'
    else:
        env_var['database'] = 'DEV_CZ'
    return env_var


def start_batch(**kwargs):
    ti = kwargs["ti"]
    window = ti.xcom_pull(key="ibc_window")

    window_start = window["window_start"]
    window_end = window["window_end"]
    batch = new_batch('IBC', window_start, window_end)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key='IBC', value=batch.get('batch_id'))


def generate_summary_and_upload_sftp(**context):
    """
    DataFrame-based implementation.
    Queries Snowflake CZ summary table → loads to DataFrame → writes CSV → uploads to S3 → uploads to Workday SFTP.
    """
    import pandas as pd
    from pathlib import Path

    ti = context["ti"]
    window = ti.xcom_pull(key="ibc_window")

    # window_start = window["window_start"]
    # window_end = window["window_end"]
    # prev_window_end = window["prev_window_end"]
    execution_date = window["execution_date"][:10]

    sf = get_snowflake_info()
    params = {
        "snowflake_user": sf["snf_user"],
        "account": sf["snf_account"],
        "warehouse": sf["warehouse"],
        "database": sf["database"],
        "schema": "financial_main",
        'snowflake_role': sf['role']
    }

    cur = SnowflakeCursor(params)
    s = snowflake_audit()
    summary_sql = f"""
        SELECT DISTINCT EMPLOYEE_ID
,TOTAL_INCENTIVE_AMOUNT
,AUDIT_PERIOD_START_DATE
,AUDIT_PERIOD_END_DATE
,FILE_CREATION_DATE
        FROM {sf['database']}.financial_main.incentive_payout_summary
        where AUDIT_PERIOD_START_DATE = '{window["window_start"]}'
          AND AUDIT_PERIOD_END_DATE = '{window["window_end"]}'
    """
    s.start_audit(cur, "incentive_payout_summary", "financial_main", dag.dag_id, "generate_summary_and_upload_sftp")
    logging.info(f"Executing summary SQL: {summary_sql}")
    cur.execute(summary_sql)
    res = cur.fetchall()
    summary_df = pd.DataFrame(res, columns=["EMPLOYEE_ID", "TOTAL_INCENTIVE_AMOUNT", "AUDIT_PERIOD_START_DATE", "AUDIT_PERIOD_END_DATE", "FILE_CREATION_DATE"])
    if res:
        s.end_success_audit(res)
    file_name = f"INCENTIVE_PAYOUT_SUMMARY_{window['window_start']}_TO_{window['window_end']}.csv"
    summary_file = Path(WORK_DIR) / file_name
    logging.info(f"Writing summary file to {summary_file}")
    summary_df.to_csv(summary_file, index=False)
    s3 = boto3.client('s3')
    run_date = (datetime.strptime(execution_date, "%Y-%m-%d") + timedelta(days=1)).date().isoformat()
    key = f"summary/run_date={run_date}/{file_name}"
    logging.info(f"Uploading summary file to S3 at {key}")
    s3.upload_file(str(summary_file), S3_BUCKET_ARCHIVE, key)

    # Upload to Workday SFTP
    ssm_client = aws_utility.create_client('ssm')
    sftp_params = aws_utility.get_ssm_params_by_path(ssm_client, '/workday/sftp/')
    sftp_host = sftp_params.get('/workday/sftp/host')
    sftp_user = sftp_params.get('/workday/sftp/username')
    sftp_pwd = sftp_params.get('/workday/sftp/password')

    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        ssh.connect(sftp_host, username=sftp_user, password=sftp_pwd)
        sftp = ssh.open_sftp()
        remote_path = f"/aws-transfer-s-cf3c7873dbea4a60b-shared-services-invh/workday_sftp_salesforce/{file_name}"
        sftp.put(str(summary_file), remote_path)
        sftp.close()
    finally:
        ssh.close()


def generate_and_email_detail_file(**context):
    """
    DataFrame-based implementation.
    Queries Snowflake CZ detail table → loads to DataFrame → writes CSV → uploads to S3 → emails the file.
    """
    import pandas as pd
    from pathlib import Path

    ti = context["ti"]
    window = ti.xcom_pull(key="ibc_window")

    # window_start = window["window_start"]
    # window_end = window["window_end"]
    # prev_window_end = window["prev_window_end"]
    execution_date = window["execution_date"][:10]

    sf = get_snowflake_info()
    params = {
        "snowflake_user": sf["snf_user"],
        "account": sf["snf_account"],
        "warehouse": sf["warehouse"],
        "database": sf["database"],
        "schema": "financial_main",
        'snowflake_role': sf['role']
    }

    cur = SnowflakeCursor(params)
    s = snowflake_audit()
    detail_sql = f"""
        SELECT DISTINCT PROPERTY_ID
,APPLICATION_TRACKING
,ACTUAL_MOVE_IN_DATE
,IS_PRELEASE_APPLICATION
,CO_BROKER_IH
,EMPLOYEE_ID
,EMPLOYEE_NAME
,EMPLOYEE_JOB_ROLE
,COST_CENTER_ID
,INCENTIVE_AMOUNT
,AUDIT_PERIOD_START_DATE
,AUDIT_PERIOD_END_DATE
,FILE_CREATION_DATE
        FROM {sf['database']}.financial_main.incentive_payout_record_details
        where AUDIT_PERIOD_START_DATE = '{window["window_start"]}'
          AND AUDIT_PERIOD_END_DATE = '{window["window_end"]}'
    """
    s.start_audit(cur, "incentive_payout_record_details", "financial_main", dag.dag_id, "generate_and_email_detail_file")
    logging.info(f"Executing detail SQL: {detail_sql}")
    cur.execute(detail_sql)
    res = cur.fetchall()
    detail_df = pd.DataFrame(res, columns=["PROPERTY_ID", "APPLICATION_TRACKING", "ACTUAL_MOVE_IN_DATE", "IS_PRELEASE_APPLICATION", "CO_BROKER_IH", "EMPLOYEE_ID", "EMPLOYEE_NAME", "EMPLOYEE_JOB_ROLE", "COST_CENTER_ID", "INCENTIVE_AMOUNT", "AUDIT_PERIOD_START_DATE", "AUDIT_PERIOD_END_DATE", "FILE_CREATION_DATE"])
    if res:
        s.end_success_audit(res)
    file_name = f"INCENTIVE_PAYOUT_DETAIL_{window['window_start']}_TO_{window['window_end']}.csv"
    detail_file = Path(WORK_DIR) / file_name
    logging.info(f"Writing detail file to {detail_file}")
    detail_df.to_csv(detail_file, index=False)
    s3 = boto3.client('s3')
    run_date = (datetime.strptime(execution_date, "%Y-%m-%d") + timedelta(days=1)).date().isoformat()
    key = f"detail/run_date={run_date}/{file_name}"
    s3.upload_file(str(detail_file), S3_BUCKET_ARCHIVE, key)

    # Email the detail file
    detail_file_name = detail_file.name

    # Load DLs from Airflow Variable
    dl_config = Variable.get("ibc_audit_email_dls", deserialize_json=True)
    recipients = list(dl_config.values())

    # SMTP config
    smtp_host = conf.get("smtp", "SMTP_HOST")
    smtp_port = conf.getint("smtp", "SMTP_PORT")
    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")
    smtp_pwd = conf.get("smtp", "SMTP_PASSWORD")

    # Email content
    subject = f"{env} - IBC Bi-Weekly Detail File | {detail_file_name}"

    body = f"""
Hi Team,

The IBC Bi-Weekly Detail file has been generated successfully for period {window["window_start"]} - {window["window_end"]}.

Detail File Name:
{detail_file_name}

Please find the detail file attached to this email.

Regards,
Data Engineering
"""

    # Build email
    msg = MIMEMultipart()
    msg["From"] = smtp_from
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject

    msg.attach(MIMEText(body, "plain"))

    # ---- Attachment ----
    with open(detail_file, "rb") as f:
        part = MIMEBase("application", "octet-stream")
        part.set_payload(f.read())

    encoders.encode_base64(part)
    part.add_header(
        "Content-Disposition",
        f'attachment; filename="{detail_file_name}"'
    )

    msg.attach(part)

    # Send email
    smtp = smtplib.SMTP(smtp_host, smtp_port)
    smtp.starttls()
    smtp.login(smtp_from, smtp_pwd)
    smtp.sendmail(smtp_from, recipients, msg.as_string())
    smtp.quit()


def generate_and_email_audit_file(**context):
    """
    DataFrame-based implementation.
    Queries Snowflake CZ audit table → loads to DataFrame → writes CSV → uploads to S3 → emails the file.
    """
    import pandas as pd
    from pathlib import Path

    ti = context["ti"]
    window = ti.xcom_pull(key="ibc_window")

    # window_start = window["window_start"]
    # window_end = window["window_end"]
    # prev_window_end = window["prev_window_end"]
    execution_date = window["execution_date"][:10]

    sf = get_snowflake_info()
    params = {
        "snowflake_user": sf["snf_user"],
        "account": sf["snf_account"],
        "warehouse": sf["warehouse"],
        "database": sf["database"],
        "schema": "financial_main",
        'snowflake_role': sf['role']
    }
    s = snowflake_audit()
    cur = SnowflakeCursor(params)
    audit_sql = f"""
        SELECT DISTINCT PROPERTY_ID
,APPLICATION_TRACKING
,ACTUAL_MOVE_IN_DATE
,IS_PRELEASE_APPLICATION
,CO_BROKER_IH
,EMPLOYEE_ID
,EMPLOYEE_NAME
,EMPLOYEE_JOB_ROLE
,COST_CENTER_ID
,MOVE_IN_DATE_OCCURED
,INCENTIVE_AMOUNT
,AUDIT_PERIOD_START_DATE
,AUDIT_PERIOD_END_DATE
,AUDIT_FILE_CREATION_DATE
,PREV_SUMMARY_FILE_CREATED_DATE
        FROM {sf['database']}.financial_main.incentive_audit_details
        where AUDIT_PERIOD_START_DATE = '{window["prev_window_start"]}'
          AND AUDIT_PERIOD_END_DATE = '{window["prev_window_end"]}'
    """
    s.start_audit(cur, "incentive_audit_details", "financial_main", dag.dag_id, "generate_and_email_audit_file")
    logging.info(f"Executing audit SQL: {audit_sql}")
    cur.execute(audit_sql)
    res = cur.fetchall()
    audit_df = pd.DataFrame(res, columns=["PROPERTY_ID", "APPLICATION_TRACKING", "ACTUAL_MOVE_IN_DATE", "IS_PRELEASE_APPLICATION", "CO_BROKER_IH", "EMPLOYEE_ID", "EMPLOYEE_NAME", "EMPLOYEE_JOB_ROLE", "COST_CENTER_ID", "MOVE_IN_DATE_OCCURED", "INCENTIVE_AMOUNT", "AUDIT_PERIOD_START_DATE", "AUDIT_PERIOD_END_DATE", "AUDIT_FILE_CREATION_DATE", "PREV_SUMMARY_FILE_CREATED_DATE"])
    if res:
        s.end_success_audit(res)
    file_name = f"INCENTIVE_PAYOUT_AUDIT_{window['prev_window_start']}_TO_{window['prev_window_end']}.csv"
    audit_file = Path(WORK_DIR) / file_name
    logging.info(f"Writing audit file to {audit_file}")
    audit_df.to_csv(audit_file, index=False)
    s3 = boto3.client('s3')
    run_date = (datetime.strptime(execution_date, "%Y-%m-%d") + timedelta(days=1)).date().isoformat()
    key = f"audit/run_date={run_date}/{file_name}"
    s3.upload_file(str(audit_file), S3_BUCKET_ARCHIVE, key)

    # Email the audit file
    audit_file_name = audit_file.name

    # Load DLs from Airflow Variable
    dl_config = Variable.get("ibc_audit_email_dls", deserialize_json=True)
    recipients = list(dl_config.values())

    # SMTP config
    smtp_host = conf.get("smtp", "SMTP_HOST")
    smtp_port = conf.getint("smtp", "SMTP_PORT")
    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")
    smtp_pwd = conf.get("smtp", "SMTP_PASSWORD")

    # Email content
    subject = f"{env} - IBC Bi-Weekly Audit File | {audit_file_name}"

    body = f"""
Hi Team,

The IBC Bi-Weekly Audit file has been generated successfully for audit period {window["prev_window_start"]} - {window["prev_window_end"]}.

Audit File Name:
{audit_file_name}

Please find the audit file attached to this email.

Regards,
Data Engineering
"""

    # Build email
    msg = MIMEMultipart()
    msg["From"] = smtp_from
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject

    msg.attach(MIMEText(body, "plain"))

    # ---- Attachment ----
    with open(audit_file, "rb") as f:
        part = MIMEBase("application", "octet-stream")
        part.set_payload(f.read())

    encoders.encode_base64(part)
    part.add_header(
        "Content-Disposition",
        f'attachment; filename="{audit_file_name}"'
    )

    msg.attach(part)

    # Send email
    smtp = smtplib.SMTP(smtp_host, smtp_port)
    smtp.starttls()
    smtp.login(smtp_from, smtp_pwd)
    smtp.sendmail(smtp_from, recipients, msg.as_string())
    smtp.quit()


def decide_audit_fn(**context):
    """
    Decision function to determine whether to run the audit.
    """
    execution_date = context["logical_date"].date()
    # Steady-state audit (TDD)
    if (execution_date + timedelta(days=1)) >= BASELINE_DATE + timedelta(days=CADENCE_DAYS):
        return "run_audit_dbt_job"

    return "skip_audit"


# ---------------------------
# DAG Definition
# ---------------------------

dag = DAG(
    dag_id="ibc_biweekly_workflow",
    default_args=DEFAULT_ARGS,
    schedule="@daily",  # DAG scheduled daily, branching enforces 14-day cadence
    catchup=True,
    max_active_runs=1,
    tags=["ibc"],
    description="Bi-weekly Incentive Based Compensation orchestration (DBT-driven)",
    on_failure_callback=email_alert,
)

with dag:
    start = DummyOperator(task_id='Begin')
    end = DummyOperator(task_id='Stop', trigger_rule=TriggerRule.NONE_FAILED)

    # Branch: compute window and decide whether to run
    decide_if_run = BranchPythonOperator(
        task_id="decide_if_run",
        python_callable=is_expected_cadence,
        provide_context=True,
    )

    compute_window_dates_task = PythonOperator(
        task_id='compute_window_dates',
        python_callable=compute_window_dates_fn,
        provide_context=True,
        on_failure_callback=handle_error
    )

    skip_run = DummyOperator(task_id="skip_run")

    start_ibc_batch = PythonOperator(
        task_id='start_ibc_batch',
        python_callable=start_batch,
        provide_context=True,
        on_failure_callback=handle_error
    )

    run_summary_dbt_job = DBTOperator(
        task_id='run_summary_dbt_job',
        job_name=f"ibc_biweekly_{env}_invh",
        timeout=5400,
        check_interval=120,
        steps_override=[
            """dbt run --select tag:IBC --vars '{"ibc_batch_id": "{{ ti.xcom_pull(key="IBC")}}",
            "move_in_start": "{{ ti.xcom_pull(key=\"ibc_window\")[\"window_start\"]}}",
            "move_in_end": "{{ ti.xcom_pull(key=\"ibc_window\")[\"window_end\"]}}"
            }' """
        ]
    )

    run_audit_dbt_job = DBTOperator(
        task_id='run_audit_dbt_job',
        job_name=f"ibc_biweekly_{env}_invh",
        timeout=5400,
        check_interval=120,
        steps_override=[
            """dbt run --select cz_ibc_incentive_audit_details --vars '{"ibc_batch_id": "{{ ti.xcom_pull(key="IBC")}}",
            "audit_period_start": "{{ ti.xcom_pull(key=\"ibc_window\")[\"prev_window_start\"]}}",
            "audit_period_end": "{{ ti.xcom_pull(key=\"ibc_window\")[\"prev_window_end\"]}}",
            "prev_summary_created_date": "{{ ti.xcom_pull(key=\"ibc_window\")[\"prev_summary_created_date\"]}}"
            }' """
        ]
    )

    generate_summary_and_upload_sftp_task = PythonOperator(
        task_id='generate_summary_and_upload_sftp',
        python_callable=generate_summary_and_upload_sftp,
        provide_context=True,
        on_failure_callback=handle_error
    )

    generate_and_email_detail_file_task = PythonOperator(
        task_id='generate_and_email_detail_file',
        python_callable=generate_and_email_detail_file,
        provide_context=True,
        on_failure_callback=handle_error
    )
    generate_and_email_audit_file_task = PythonOperator(
        task_id='generate_and_email_audit_file',
        python_callable=generate_and_email_audit_file,
        provide_context=True,
        on_failure_callback=handle_error
    )
    skip_audit = DummyOperator(task_id='skip_audit')
    decide_audit = BranchPythonOperator(
        task_id="decide_audit",
        python_callable=decide_audit_fn,
        provide_context=True,
        on_failure_callback=handle_error
    )
    start >> decide_if_run
    decide_if_run >> [skip_run, compute_window_dates_task]

    compute_window_dates_task >> start_ibc_batch >> run_summary_dbt_job >> generate_summary_and_upload_sftp_task >> generate_and_email_detail_file_task >> decide_audit
    decide_audit >> run_audit_dbt_job >> generate_and_email_audit_file_task >> end
    decide_audit >> skip_audit >> end
    skip_run >> end
