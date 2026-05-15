from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
from datetime import datetime, timedelta
import boto3
from custom.common.email_alert import email_alert, email_on_success, _get_smtp_obj
from airflow.models import Variable
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from custom.common.snowflake_utility import SnowflakeCursor
import logging
from airflow.sensors.python import PythonSensor
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.configuration import conf
from airflow.exceptions import AirflowFailException


default_args = {
    "owner": "data-and-analytics",
    "start_date": datetime(2025, 11, 1),
    "provide_context": True,
    "retries": 1,
}


env = Variable.get("env")


dag = DAG(
    "3pm_report_workflow",
    default_args=default_args,
    max_active_runs=1,
    schedule_interval="30 11 * * *",  # runs daily at 11:30 UTC
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    catchup=False
)


# function to get information about snowflake client
def get_snowflake_info():
    logging.info("Getting Snowflake environment info...")
    env_value = Variable.get("env")

    session = boto3.session.Session()
    ssm_client = session.client("ssm", region_name="us-east-1")

    response = ssm_client.get_parameters_by_path(
        Path="/users/snowflake/",
        Recursive=True,
        WithDecryption=True
    )

    ssm_params = {param["Name"]: param["Value"] for param in response["Parameters"]}

    env_var = {
        "env": env_value,
        "snf_account": ssm_params.get("/users/snowflake/account"),
        "snf_user": ssm_params.get("/users/snowflake/account/user"),
        "snf_key": ssm_params.get("/users/snowflake/account/password")
    }

    # Set dynamic warehouse
    if env_value == "prod":
        env_var["warehouse"] = "SVC_PROD_ETL_S_WAREHOUSE"
    else:
        env_var["warehouse"] = "SVC_ETL_S_WAREHOUSE"

    env_var["schema"] = "IMG_MAIN"
    env_var["database"] = f"{env_value}_CZ".upper()
    return env_var


def get_snowflake_cursor(sf_secret):
    params = {
        "snowflake_user": sf_secret["snf_user"],
        "password": sf_secret["snf_key"],
        "account": sf_secret["snf_account"],
        "warehouse": sf_secret["warehouse"],
        "database": sf_secret["database"],
        "schema": sf_secret["schema"],
        "snowflake_role": f"svc_{sf_secret['env']}_etl_role"
    }
    return SnowflakeCursor(params)


# function to check if EDW load is completed
def check_edw_status(**kwargs):
    sf_secret = get_snowflake_info()
    sf_cur = get_snowflake_cursor(sf_secret)
    query = f"SELECT COUNT(*) AS COUNT FROM {sf_secret['env']}_TZ.EDW.SNF_EDW_LOAD_STATUS WHERE CAST(INSERTDATETIME AS DATE) = CURRENT_DATE() AND STATUS = 'COMPLETED'"
    logging.info("EDW load check...")
    sf_cur.execute(query)
    response_all = sf_cur.fetchall()
    response = response_all[0][0]
    logging.info(f"Returned Response is {response}")
    if response >= 1:
        return True
    return False


def get_3PM_ondemand_var():

    # Reads the admin override Airflow variable:
    #     "enabled": Y/N,
    #     "owner_entity": ["INVH", "ABC"]   # or "INVH"
    #     "run_date": "20250114"   # optional YYYYMMDD
    # Returns the owner entity or None.

    try:
        config = Variable.get("3PM_outbound_ondemand", deserialize_json=True)
    except Exception:
        logging.info("Custom outbound ondemand variable not found. Running full outbound.")
        return None

    enabled = config.get("enabled", "N").upper() == "Y"
    owner_entity = config.get("owner_entity")
    run_date = config.get("run_date")

    if enabled:
        # Ensure list format
        if isinstance(owner_entity, str):
            owner_entity = [owner_entity]

        logging.info(
            f"3PM ON-DEMAND ENABLED → owners={owner_entity}, run_date={run_date}"
        )

        return {
            "owner_entities": owner_entity,
            "run_date": run_date
        }

    logging.info("Running for all owner entities.")
    return None


def get_glue_script_args():
    custom_outbound_ondemand = get_3PM_ondemand_var()
    # fetching report_type variable
    try:
        config = Variable.get("3PM_report_type", deserialize_json=True)
        report_type = config.get("report_type") or ["IS", "BS", "TB"]

    except Exception:
        logging.info("Report type variable not found. Defaulting to all report types.")
        report_type = ["IS", "BS", "TB"]

    if isinstance(report_type, str):
        report_type = [report_type]

    args = {
        "--environment": env,
        "--report_type": ",".join(r.strip() for r in report_type)
    }

    if custom_outbound_ondemand:
        # Convert list → comma-separated string
        owner_csv = ",".join(e.strip() for e in custom_outbound_ondemand["owner_entities"])
        args["--owner_entity"] = owner_csv

        if custom_outbound_ondemand.get("run_date"):
            args["--run_date"] = custom_outbound_ondemand["run_date"]

    logging.info(f" Glue script arguments being passed: {args}")
    return args


def run_reports_or_skip(**kwargs):
    execution_date = kwargs["execution_date"]
    day = execution_date.day

    day_var = int(Variable.get("3PM_generate_report_date"))

    if day == day_var:
        return "generate_reports"
    else:
        return "skip_generate_reports"


def send_email_notification(**kwargs):
    sf_secret = get_snowflake_info()
    cursor = get_snowflake_cursor(sf_secret)
    env = sf_secret["env"].upper()

    mismatch_query = f"""SELECT COUNT(*) FROM (SELECT OWNER_ENTITY, REPORT_TYPE, STATUS, ROW_NUMBER()
                        OVER ( PARTITION BY OWNER_ENTITY, REPORT_TYPE ORDER BY CREATED_AT DESC) AS rn
                        FROM QUALITY.{env}.DATA_EXPORT_VALIDATION_LOG_3PM
                        WHERE CAST(CREATED_AT AS DATE) = CURRENT_DATE()
                        ) latest
                        WHERE latest.rn = 1
                        AND latest.STATUS != 'PASS';"""

    cursor.execute(mismatch_query)
    mismatch_count = cursor.fetchone()[0]

    if mismatch_count > 0:
        raise AirflowFailException(
            f"3PM validation check failed: {mismatch_count} latest records did not pass validation. Possible data mismatch or upload issues. Check logs in QUALITY.{env}.DATA_EXPORT_VALIDATION_LOG_3PM."
        )

    query = f"""SELECT OWNER_ENTITY, REPORT_TYPE, SOURCE_COUNT FROM (SELECT OWNER_ENTITY, REPORT_TYPE, SOURCE_COUNT,STATUS,
                ROW_NUMBER() OVER ( PARTITION BY OWNER_ENTITY, REPORT_TYPE ORDER BY CREATED_AT DESC) AS rn
                FROM QUALITY.{env}.DATA_EXPORT_VALIDATION_LOG_3PM
                WHERE CAST(CREATED_AT AS DATE) = CURRENT_DATE()
                ) latest
                WHERE latest.rn = 1
                AND latest.STATUS = 'PASS'
                ORDER BY OWNER_ENTITY, REPORT_TYPE;"""

    cursor.execute(query)
    rows = cursor.fetchall()

    # Fail Task if No Rows
    if not rows:
        raise AirflowFailException("No validation records found for today's run. Email not sent.")

    auxiliaryList = Variable.get("3pm_email_notification_list", deserialize_json=True)
    NOTIFICATION_LIST = list(auxiliaryList.values())

    if not NOTIFICATION_LIST:
        raise AirflowFailException("Email recipient list is empty in Variable '3pm_email_notification_list'.")

    # Build Email HTML Body
    body = """
    <html>
    <body>
        <p>Hello Team,</p>
        <p>The 3PM financial reports have been generated successfully. Below is the summary:</p>

        <table border="1" cellpadding="5" cellspacing="0" style="border-collapse:collapse;">
            <tr>
                <th>Owner Entity</th>
                <th>Report Type</th>
                <th>No of Rows</th>
            </tr>
    """

    for owner_entity, report_type, source_count in rows:
        body += f"""
            <tr>
                <td>{owner_entity}</td>
                <td>{report_type}</td>
                <td>{source_count}</td>
            </tr>
        """

    body += """
        </table>
        <br/>
        <p>Regards,<br/>IMG Team</p>
    </body>
    </html>
    """

    obj = _get_smtp_obj()
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    recipients = NOTIFICATION_LIST
    msg = MIMEMultipart('alternative')
    msg['Subject'] = "3PM Report generated Summary"
    msg['From'] = smtp_from
    msg['To'] = ", ".join(recipients)
    msg.attach(MIMEText(body, 'html'))
    logging.info(f"Sending validation summary email to: {recipients}")

    obj.sendmail(
        from_addr=smtp_from,
        to_addrs=recipients,
        msg=msg.as_string()
    )


sensor_task = PythonSensor(
    task_id='sensor_task',
    python_callable=check_edw_status,
    poke_interval=300,
    soft_fail=True,
    timeout=3600,
    mode='poke',
    dag=dag,
)


run_3pm_dbt_task = DBTOperator(
    task_id='3pm_dbt_job',
    job_name=f"financial-base-table-job-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:3pm'''
    ],
    dag=dag
)


generate_reports = GlueJobOperator(
    task_id='generate_reports',
    job_name=f"financial-reports-3pm-outbound-{env}-invh",
    script_args=get_glue_script_args(),
    retries=0,  # override DAG default
    dag=dag, on_failure_callback=email_alert
)


skip_generate_reports = DummyOperator(
    task_id="skip_generate_reports",
    dag=dag
)


branch_task = BranchPythonOperator(
    task_id="branch_run_reports",
    python_callable=run_reports_or_skip,
    provide_context=True,
    dag=dag
)


email_success_notification_task = PythonOperator(
    task_id="send_email_notification",
    python_callable=send_email_notification,
    provide_context=True,
    dag=dag
)


start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)
end_report = DummyOperator(task_id="end_report", dag=dag)


start >> sensor_task >> run_3pm_dbt_task >> branch_task


# Branches:
branch_task >> generate_reports >> email_success_notification_task >> end_report
branch_task >> skip_generate_reports >> end
