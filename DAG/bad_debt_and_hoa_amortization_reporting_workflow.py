from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
from datetime import datetime, timedelta
from custom.common.email_alert import email_alert, email_on_success, _get_smtp_obj
from airflow.models import Variable
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import logging
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.configuration import conf
from airflow.exceptions import AirflowFailException
from airflow.models.xcom_arg import XComArg

default_args = {
    "owner": "data-and-analytics",
    "start_date": datetime(2025, 2, 3),
    "provide_context": True,
    "retries": 1,
}

env = Variable.get("env")

dag = DAG(
    "bad_debt_and_hoa_amortization_report_workflow",
    default_args=default_args,
    max_active_runs=1,
    schedule_interval="0 12 * * *",  # runs daily at 6:00 CST
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    catchup=False
)


def get_sox_ondemand_var():
    # Reads the admin override Airflow variable:
    #     "enabled": Y/N,
    #     "report_type": ["SDL", "AR",...]   # or "INVH"
    #     "run_date": ["2025-12-01",...]   # optional YYYYMMDD
    # Returns the owner entity or None.
    try:
        config = Variable.get("bad_debt_and_hoa_amortization_on_demand", deserialize_json=True)
    except Exception:
        logging.info("Custom outbound ondemand variable not found. Running full outbound.")
        return None

    enabled = config.get("enabled", "N").upper() == "Y"
    report_type = config.get("report_type")
    run_date = config.get("run_date")
    if enabled:
        # Ensure list format
        if isinstance(report_type, str):
            report_type = [report_type]

        if isinstance(run_date, str):
            run_date = [run_date]

        logging.info(
            f"3PM ON-DEMAND ENABLED → report_type={report_type}, run_date={run_date}"
        )

        return {
            "report_types": report_type,
            "run_dates": run_date
        }
    else:
        logging.info("Running for all report types.")
        return None


def get_glue_script_args(**kwargs):
    args = {}
    try:
        custom_outbound_ondemand = get_sox_ondemand_var()
        execution_date = kwargs["execution_date"]
        day = execution_date.day
        # generate dynamic args
        hoa_date = int(Variable.get("bad_debt_and_hoa_amortization_generate_report_date_hoa"))
        sdl_date = int(Variable.get("bad_debt_and_hoa_amortization_generate_report_date"))
        report_type = []
        # generate HOA report on day of month
        if day == hoa_date:
            report_type.append("HOA")
        # generate SDL report on day of month
        if day == sdl_date:
            report_type.append("SDL")
        # generate AR report daily
        report_type.append("AR")

        print(f'day {day}')
        print(f'day_sdl {sdl_date}')
        print(f'day_hoa {hoa_date}')
    except Exception:
        logging.info("Report type variable not found. Defaulting to all report types.")
        report_type = ["AR", "SDL", "HOA"]
    if isinstance(report_type, str):
        report_type = [report_type]

    if not report_type:
        args = {
            "--environment": env,
            "--report_type": "default"
        }
    else:
        args = {
            "--environment": env,
            "--report_type": ",".join(r.strip() for r in report_type)
        }
    # Add custom on-demand args if present
    if custom_outbound_ondemand:
        # Convert list → comma-separated string
        report_type_csv = ",".join(e.strip() for e in custom_outbound_ondemand["report_types"])
        args["--on_demand_report_type"] = report_type_csv
        run_date_csv = ",".join(e.strip() for e in custom_outbound_ondemand["run_dates"])
        args["--on_demand_run_date"] = run_date_csv

    logging.info(f" Glue script arguments being passed: {args}")
    return args


def send_email_notification(**kwargs):
    auxiliaryList = Variable.get("bad_debt_and_hoa_amortization_email_notification_list", deserialize_json=True)
    NOTIFICATION_LIST = list(auxiliaryList.values())

    if not NOTIFICATION_LIST:
        raise AirflowFailException("Email recipient list is empty in Variable 'bad_debt_and_hoa_amortization_email_notification_list'.")

    # Build Email HTML Body
    body = """
    <html>
    <body>
        <p>Hello Team,</p>
        <p>The BAD DEBT AND HOA AMORTIZATION financial reports have been generated successfully.
    """

    body += """
        <p>Regards,<br/>Team</p>
    </body>
    </html>
    """

    obj = _get_smtp_obj()
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    recipients = NOTIFICATION_LIST
    msg = MIMEMultipart('alternative')
    msg['Subject'] = "BAD DEBT AND HOA AMORTIZATION Report generated Summary"
    msg['From'] = smtp_from
    msg['To'] = ", ".join(recipients)
    msg.attach(MIMEText(body, 'html'))
    logging.info(f"Sending validation summary email to: {recipients}")

    obj.sendmail(
        from_addr=smtp_from,
        to_addrs=recipients,
        msg=msg.as_string()
    )


run_bad_debt_and_hoa_amortization_report_dbt_task = DBTOperator(
    task_id='bad_debt_and_hoa_amortization_report_dbt_job',
    job_name=f"bad_debt_and_hoa_amortization_report_{Variable.get('env')}_invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:bad_debt_and_hoa_amortization_report'''
    ],
    dag=dag
)

build_glue_args = PythonOperator(
    task_id="build_glue_args",
    python_callable=get_glue_script_args,
    provide_context=True,
    dag=dag
)

generate_reports = GlueJobOperator(
    task_id='generate_reports',
    job_name=f"financial-reports-bad-debt-and-hoa-amortization-outbound-{env}-invh",
    script_args=XComArg(build_glue_args),
    retries=0,  # override DAG default
    dag=dag, on_failure_callback=email_alert
)

email_success_notification_task = PythonOperator(
    task_id="send_email_notification",
    python_callable=send_email_notification,
    provide_context=True,
    dag=dag
)

start = DummyOperator(task_id="start_dag", dag=dag)
end_report = DummyOperator(task_id="end_report", dag=dag)

start >> run_bad_debt_and_hoa_amortization_report_dbt_task >> build_glue_args >> generate_reports >> email_success_notification_task >> end_report
