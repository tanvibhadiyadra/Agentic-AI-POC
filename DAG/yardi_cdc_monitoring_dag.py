from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy_operator import DummyOperator

from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from airflow.models import Variable
from airflow.configuration import conf


import logging
import boto3
import json
import traceback
import pendulum
import smtplib

from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import timedelta

env = Variable.get("env")
S3_BUCKET = f"datalake-data-and-analytics-{env}-invh"


def get_s3_result_key(execution_ts: str) -> str:
    return f"yardi_cdc/results/cdc_check_result_{execution_ts}.json"


def _get_email_list(variable_name: str) -> list:
    """
    Safely fetch an Airflow Variable that may be:
      - absent / None
      - a plain string:  "user@example.com"
      - a JSON string:   '["user1@example.com", "user2@example.com"]'
    Always returns a flat list of strings.
    """
    raw = Variable.get(variable_name, default_var=None)

    if not raw:
        return []

    try:
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return parsed
        return [str(parsed)]
    except json.JSONDecodeError:
        # Plain string, not JSON — treat as single address
        return [raw.strip()]


# working SMTP pattern in your environment.

def _get_smtp_obj():
    smtp_host = conf.get("smtp", "SMTP_HOST")
    smtp_port = conf.getint("smtp", "SMTP_PORT")
    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")
    smtp_pwd = conf.get("smtp", "SMTP_PASSWORD")
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


# DEFAULT ARGS

default_args = {
    "owner": "data-and-analytics",
    "depends_on_past": False,
    "start_date": pendulum.now("America/Chicago").subtract(days=1),
    "provide_context": True,
    "retries": 0
}

# DAG

dag = DAG(
    dag_id="yardi_cdc_monitoring_dag",
    default_args=default_args,
    catchup=False,
    schedule_interval="30 3,14 * * *",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
)

# ERROR HANDLER


def handle_error(context):

    env_value = Variable.get("env")
    execution_date = context["execution_date"].strftime("%Y-%m-%d")
    exception = context.get("exception")
    ti = context["task_instance"]

    logging.info(f"Task {ti.task_id} failed in DAG {ti.dag_id}")

    try:

        error_json_object = json.dumps(
            "".join(
                traceback.format_exception(
                    type(exception),
                    value=exception,
                    tb=exception.__traceback__
                )
            ).strip()
        )

        file_name = (
            f"yardi_cdc/errors/"
            f"error_date={execution_date}/"
            f"{ti.task_id}.json"
        )

        s3 = boto3.resource("s3")

        s3.Object(
            f"datalake-data-and-analytics-{env_value}-invh",
            file_name
        ).put(Body=error_json_object)

    except Exception as err:
        logging.error(err)
        raise err


# GET SNOWFLAKE INFO

def get_snowflake_info():

    ssm_client = aws_utility.create_client("ssm")
    env_value = Variable.get("env")

    ssm_params = aws_utility.get_ssm_params_by_path(
        ssm_client,
        "/users/snowflake/"
    )

    snf_acc_value = ssm_params.get("/users/snowflake/account")
    snf_user_value = ssm_params.get("/users/snowflake/account/user")

    env_var = {
        "env": env_value,
        "snf_account": snf_acc_value,
        "snf_user": snf_user_value
    }

    if env_value.upper() in ["DEV", "QA"]:
        env_var["warehouse"] = "SVC_ETL_XS_WAREHOUSE"
    elif env_value.upper() == "PROD":
        env_var["warehouse"] = "SVC_PROD_ETL_XS_WAREHOUSE"

    env_var["role"] = f"SVC_{env_value.upper()}_ETL_ROLE"
    env_var["schema"] = "YARDI_REPLICATE"
    env_var["database"] = env_value.upper() + "_RCZ"

    return env_var


# FETCH TABLE LIST FROM SNOWFLAKE

def fetch_table_list(**kwargs):

    logging.info("Fetching table list from Snowflake")

    sf_secret = get_snowflake_info()

    params = {
        "snowflake_user": sf_secret["snf_user"],
        "account": sf_secret["snf_account"],
        "warehouse": sf_secret["warehouse"],
        "database": sf_secret["database"],
        "schema": sf_secret["schema"],
        "snowflake_role": sf_secret["role"]
    }

    snowflake_cur = SnowflakeCursor(params)

    query = f"""
    SELECT
        LISTAGG(
            '''' || TABLE_NAME || '''',
            ','
        )
        WITHIN GROUP (ORDER BY TABLE_NAME)
    FROM {sf_secret['database']}.INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = 'YARDI_REPLICATE'
      AND TABLE_NAME NOT LIKE '%__CT'
      AND TABLE_NAME NOT LIKE 'ATTREP%'
    """

    logging.info(query)

    snowflake_cur.execute(query)
    result = snowflake_cur.fetchall()
    table_string = result[0][0]

    logging.info(f"Table List: {table_string}")

    kwargs["ti"].xcom_push(key="table_list", value=table_string)


# CHECK CDC RESULT AND SEND ALERT EMAIL IF NEEDED

def check_cdc_result_and_notify(**kwargs):

    execution_ts = kwargs["ts_nodash"]
    s3_key = get_s3_result_key(execution_ts)

    logging.info(f"Reading CDC result from s3://{S3_BUCKET}/{s3_key}")

    s3 = boto3.client("s3")

    try:
        response = s3.get_object(Bucket=S3_BUCKET, Key=s3_key)
        result = json.loads(response["Body"].read().decode("utf-8"))

    except s3.exceptions.NoSuchKey:
        logging.error(
            f"CDC result file not found at s3://{S3_BUCKET}/{s3_key}. "
            "The Glue job likely failed before writing results. "
            "Check the check_cdc_via_glue task logs."
        )
        return

    cdc_disabled_tables = result.get("cdc_disabled_tables", [])
    total_checked = result.get("total_checked", 0)

    logging.info(f"Total tables checked : {total_checked}")
    logging.info(f"CDC disabled tables  : {cdc_disabled_tables}")

    if not cdc_disabled_tables:
        logging.info("All tables have CDC enabled. No alert needed.")
        return

    recipients = _get_email_list("EDW_ALERT_EMAIL")

    if not recipients:
        logging.warning(
            "CDC-disabled tables found but no recipients configured. "
            "Set EDW_ALERT_EMAIL in Airflow Variables."
        )
        return

    env_upper = Variable.get("env").upper()
    execution_date = kwargs.get("execution_date")
    dag_id = kwargs.get("dag").dag_id

    subject = f"[CDC WARNING] Yardi Tables with CDC Disabled — {env_upper}"

    table_rows = "".join(
        f"<tr><td style='padding:4px 12px; font-family:monospace;'>{t}</td></tr>"
        for t in cdc_disabled_tables
    )

    smtp_body = f"""
    <html><head></head><body>

    <p>The Yardi CDC monitoring job completed successfully, but the following
    <b>{len(cdc_disabled_tables)}</b> table(s) currently have
    <b>CDC replication disabled</b> in SQL Server:</p>

    <table border="1" cellspacing="0" cellpadding="0"
           style="border-collapse:collapse;">
      <thead>
        <tr><th style="padding:4px 12px;">Table Name</th></tr>
      </thead>
      <tbody>{table_rows}</tbody>
    </table>

    <p>
    <b>Environment:</b> {env_upper}<br>
    <b>DAG:</b> {dag_id}<br>
    <b>Execution Date:</b> {execution_date}<br>
    <b>Total Tables Checked:</b> {total_checked}
    </p>

    </body></html>
    """

    logging.warning(
        f"Sending CDC-disabled alert for {len(cdc_disabled_tables)} "
        f"table(s) to: {recipients}"
    )

# SMTP

    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")

    msg = MIMEMultipart()
    msg["From"] = smtp_from
    msg["To"] = ", ".join(recipients)
    msg["Subject"] = subject
    msg.attach(MIMEText(smtp_body, "html"))

    obj = _get_smtp_obj()
    obj.sendmail(
        from_addr=smtp_from,
        to_addrs=recipients,
        msg=msg.as_string()
    )
    obj.quit()

    logging.info("CDC warning email sent. Task completing successfully.")

# ── TASKS ────────────────────────────────────────────────────────────────────


start = DummyOperator(task_id="start", dag=dag)

fetch_tables = PythonOperator(
    task_id="fetch_tables_from_snowflake",
    python_callable=fetch_table_list,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error
)

table_list_template = (
    "{{ ti.xcom_pull("
    "task_ids='fetch_tables_from_snowflake', "
    "key='table_list') }}"
)

run_glue_job = GlueJobOperator(
    task_id="check_cdc_via_glue",
    job_name=f"edw-datalake-yardi-cdc-monitor-{env}-invh",
    script_args={
        "--TASK_ID": "check_cdc",
        "--DAG_ID": "{{ dag.dag_id }}",
        "--TABLE_LIST": table_list_template,
        "--EXECUTION_TS": "{{ ts_nodash }}",
    },
    dag=dag,
    on_failure_callback=handle_error
)

notify_cdc_status = PythonOperator(
    task_id="notify_cdc_disabled_tables",
    python_callable=check_cdc_result_and_notify,
    provide_context=True,
    dag=dag,
)

end = DummyOperator(task_id="end", dag=dag)

# DAG FLOW

start >> fetch_tables >> run_glue_job >> notify_cdc_status >> end
