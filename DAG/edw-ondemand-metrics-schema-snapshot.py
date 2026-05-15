from airflow import DAG
from airflow.configuration import conf
from airflow.models import Variable
from airflow.operators.dummy import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from custom.common.aws_utility import aws_utility
from custom.common.email_alert import email_alert
from custom.common.snowflake_utility import SnowflakeCursor
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import logging
import pendulum
import smtplib


default_args = {
    "owner": "data-and-analytics",
    "start_date": pendulum.datetime(2026, 4, 7, tz="America/Chicago"),
    "provide_context": True,
    "retries": 0,
}

dag = DAG(
    "edw-ondemand-metrics-schema-snapshot",
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval=None,
    on_failure_callback=email_alert,
)


def _get_smtp_obj():
    smtp_host = conf.get("smtp", "SMTP_HOST")
    smtp_port = conf.getint("smtp", "SMTP_PORT")
    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")
    smtp_pwd = conf.get("smtp", "SMTP_PASSWORD")
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def _send_status_email(status, details):
    env = Variable.get("env", default_var="dev").upper()
    recipients = Variable.get("EDW_ALERT_EMAIL")
    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")

    subject = f"Metrics Schema Snapshot {status} - {env}"
    body = f"""
    <html>
    <body>
    <p>DAG: {dag.dag_id}</p>
    <p>Status: {status}</p>
    <p>Details: {details}</p>
    <p>Timestamp: {datetime.utcnow().isoformat()} UTC</p>
    </body>
    </html>
    """

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"] = smtp_from
    msg.attach(MIMEText(body, "html"))

    smtp_obj = _get_smtp_obj()
    smtp_obj.sendmail(to_addrs=recipients, from_addr=smtp_from, msg=msg.as_string())
    smtp_obj.quit()


def execute_metrics_schema_snapshot_stored_procedure(**_context):
    env = Variable.get("env")
    ssm_client = aws_utility.create_client("ssm")
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, "/users/snowflake/")
    params = {
        "snowflake_user": ssm_params.get("/users/snowflake/account/user"),
        "account": ssm_params.get("/users/snowflake/account"),
        "warehouse": ssm_params.get("/users/snowflake/account/warehouse"),
        "database": f"{env.upper()}_TZ",
        "schema": "EDW",
        "snowflake_role": f"svc_{env}_etl_role",
    }

    if env.upper() in ["DEV", "QA"]:
        params["warehouse"] = "SVC_EDW_XS_WAREHOUSE"
    elif env.upper() == "PROD":
        params["warehouse"] = "SVC_EDW_PROD_XS_WAREHOUSE"

    sp_config = Variable.get(
        "EDW_METRICS_SCHEMA_SNAPSHOT_CONFIG",
        deserialize_json=True,
    )

    configured_database_name = sp_config.get("database_name")
    configured_schema_name = sp_config.get("schema_name")
    configured_date_format = sp_config.get("date_format")

    if not configured_database_name or not configured_schema_name or not configured_date_format:
        raise ValueError(
            "Airflow Variable EDW_METRICS_SCHEMA_SNAPSHOT_CONFIG must include "
            "database_name, schema_name, and date_format."
        )

    procedure_name = "SP_METRICS_SCHEMA_SNAPSHOT"
    sp_args = {
        "database_name": configured_database_name,
        "schema_name": configured_schema_name,
        "date_format": configured_date_format,
    }
    sp_call = (
        f"CALL {params['database']}.{params['schema']}.{procedure_name}("
        f"'{sp_args['database_name']}', "
        f"'{sp_args['schema_name']}', "
        f"'{sp_args['date_format']}'"
        f")"
    )

    cursor = None
    try:
        cursor = SnowflakeCursor(params)
        logging.info("Connected to Snowflake")
        logging.info("Executing stored procedure: %s", sp_call)
        cursor.execute(sp_call)
        logging.info("Stored procedure completed successfully")
    except Exception as exc:
        logging.exception("Stored procedure execution failed")
        raise exc
    finally:
        if cursor is not None:
            cursor.close()


def send_success_email(**_context):
    _send_status_email("SUCCESS", "METRICS_SCHEMA_SNAPSHOT stored procedure executed successfully.")


def send_failure_email(**_context):
    _send_status_email("FAILURE", "METRICS_SCHEMA_SNAPSHOT stored procedure failed. Check Airflow logs.")


start_extract = DummyOperator(task_id="start_extract", dag=dag)

run_metrics_schema_snapshot_sp = PythonOperator(
    task_id="run_metrics_schema_snapshot_sp",
    python_callable=execute_metrics_schema_snapshot_stored_procedure,
    provide_context=True,
    dag=dag,
    on_failure_callback=email_alert,
)

notify_success = PythonOperator(
    task_id="notify_success",
    python_callable=send_success_email,
    provide_context=True,
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag,
)

notify_failure = PythonOperator(
    task_id="notify_failure",
    python_callable=send_failure_email,
    provide_context=True,
    trigger_rule=TriggerRule.ONE_FAILED,
    dag=dag,
)

end_extraction = DummyOperator(
    task_id="end_extraction",
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)

start_extract >> run_metrics_schema_snapshot_sp
run_metrics_schema_snapshot_sp >> notify_success >> end_extraction
run_metrics_schema_snapshot_sp >> notify_failure >> end_extraction
