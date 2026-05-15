from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.python_operator import BranchPythonOperator
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.configuration import conf
from custom.common.email_alert import email_alert
from custom.common.batch import new_batch
from airflow.models import Variable
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
import logging
import pendulum
import pytz
import smtplib
from datetime import date, timedelta, datetime
from calendar import monthrange
from custom.common.aws_utility import aws_utility
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from io import StringIO
from pandas import DataFrame
import pandas as pd


default_args = {
    "owner": "data-and-analytics",
    'start_date': pendulum.datetime(2025, 5, 1, tz="America/Chicago"),
    "provide_context": True,
    "retries": 1,
}


def check_run_date():
    """Check if today's date is within the configured run window.

    Airflow variable: debt_reporting_run_window (JSON)
    Example: {"include_last_day": true, "start_day": 1, "end_day": 15}
    """
    today = datetime.now()
    day_of_month = today.day
    last_day_of_month = monthrange(today.year, today.month)[1]

    run_window_cfg = Variable.get(
        "debt_reporting_run_window",
        default_var={"include_last_day": True, "start_day": 1, "end_day": 15},
        deserialize_json=True,
    )

    include_last_day = run_window_cfg.get("include_last_day", True)
    start_day = int(run_window_cfg.get("start_day", 1))
    end_day = int(run_window_cfg.get("end_day", 15))

    in_monthly_range = start_day <= day_of_month <= end_day
    is_last_day = include_last_day and day_of_month == last_day_of_month

    if is_last_day or in_monthly_range:
        logging.info("Date check passed. DAG will execute (day %d of month)", day_of_month)
        return "start_batch_task"
    else:
        logging.info("Date check failed. DAG will skip (day %d of month is outside valid range)", day_of_month)
        return "end_task"


def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


# function to get information about snowflake client
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')
    logging.info('Getting env info')
    env_value = Variable.get('env')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    env_var = {'env': env_value,
               "snf_account": ssm_params.get('/users/snowflake/account'),
               "snf_user": ssm_params.get('/users/snowflake/account/user'),
               "snf_key": ssm_params.get('/users/snowflake/account/password')}

    # setting enviroment variable
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'FINANCIAL_MAIN'
    env_var['database'] = f'{env_value}_CZ'.upper()
    return env_var


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    env = sf_secret['env']

    source_name = "debt_reporting"
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, source_name)
    cursor.execute(get_batch_sql)
    batch_info = cursor.fetchall()

    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]

    logging.info(f"Start date: {start_date}")
    LATZ = pytz.timezone('America/Chicago')
    end_date = datetime.now(LATZ)

    batch = new_batch(source_name, start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key=source_name, value=batch.get('batch_id'))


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


def send_email(audit_data):
    '''This function helps in sending mail for the duplicates found.'''
    todays_date = date.today()
    date_formatted = todays_date.strftime("%Y_%d_%m")
    filename = "DEBT_REPORTING_DATA_ISSUES_" + date_formatted + ".csv"
    message = 'Please find the excel attached with the details of issues found in Debt Reporting run today.'
    obj = _get_smtp_obj()
    alert_to = Variable.get("debt_reporting_exceptions_dl", deserialize_json=True)
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    env = Variable.get('env').upper()
    subject = f'Debt Reporting Run Exceptions Found in {env} for {date_formatted}.'

    # create MIME object
    msg = MIMEMultipart()
    smtp_body = """
        <html>
        <head></head>
        <body>
        <p>Hello Team,</p>
        <p>{message}</p>
        </body>
        </html>
        """.format(message=message)

    msg['From'] = smtp_from
    msg['Subject'] = f"{subject} in {env}"
    mime_body = MIMEText(smtp_body, 'html')
    msg.attach(mime_body)

    textstream = StringIO()
    audit_data.to_csv(textstream, index=False)
    msg.attach(MIMEApplication(textstream.getvalue(), Name=filename))

    obj.sendmail(to_addrs=alert_to, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()
    logging.info("Mail Sent")


def send_exception_report(portfolio, **kwargs):
    sf_secret = get_snowflake_info()
    snowflake_cur = set_connection_to_snowflake(sf_secret)
    env = sf_secret['env']
    batch_id = kwargs['ti'].xcom_pull(key="debt_reporting")
    logging.info(batch_id)
    get_batch_sql = f"SELECT * FROM {env}_CZ.FINANCIAL_ANALYSIS.{portfolio.upper()}_DEBT_REPORTING_EXCEPTIONS WHERE BATCH_ID = '{batch_id}'"
    logging.info(get_batch_sql)
    snowflake_cur.execute(get_batch_sql)
    pd.set_option('display.max_colwidth', 0)
    audit_data = DataFrame(snowflake_cur.fetchall(), columns=[
        i[0] for i in snowflake_cur.description()])

    if len(audit_data) > 0:
        send_email(audit_data)
        logging.info("Some issues have been found in data, mail sent!")
    else:
        logging.info("No issue records found for today")


with DAG(
    "edw-debt-reporting-dag",
    default_args=default_args,
    max_active_runs=1,
    schedule_interval=None,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    catchup=False
) as dag:

    # dummy operator tasks
    start_task = DummyOperator(
        task_id='start_task',
        dag=dag
    )

    end_task = DummyOperator(
        task_id='end_task',
        dag=dag
    )

    debt_reporting_markets = Variable.get("debt_reporting_markets", deserialize_json=True)

    start_batch_task = PythonOperator(
        task_id="start_batch_task",
        python_callable=start_batch,
        provide_context=True,
        dag=dag
    )

    check_date_task = BranchPythonOperator(
        task_id="check_run_date",
        python_callable=check_run_date,
        provide_context=True,
        dag=dag
    )

    debt_reporting_tz_models = DBTOperator(
        task_id="trigger_debt_reporting_tz_models",
        job_name=f"nuveen-debt-reporting-job-{Variable.get('env')}-invh",
        steps_override=[
            '''dbt run --select tz_account_tree_lookup.sql tz_factgltotal.sql --vars '{"provider":"Debt_Reporting", "debt_reporting_batch_id": "{{ti.xcom_pull(key="debt_reporting")}}"}' '''
        ],
        dag=dag,
        timeout=5400,
        check_interval=120,
    )

    for i, config in debt_reporting_markets.items():

        # Nuveen and Starwood use their own tags and dbt Cloud jobs; all others use the shared debt_reporting tag and job
        if i in ('nuveen', 'starwood'):
            dbt_tag = f'{i}_debt_reporting'
            job_name = f'{i}-debt-reporting-job-{Variable.get("env")}-invh'
        else:
            dbt_tag = 'debt_reporting'
            job_name = f'debt-reporting-job-{Variable.get("env")}-invh'

        dbt_job_task = DBTOperator(
            task_id=f"trigger_dbt_job_{i}",
            job_name=job_name,
            steps_override=[
                f'''dbt run --select tag:"{dbt_tag}" --vars '{{"provider":"{i.upper()}", "scode":"{config.get('scode', 'unknown')}", "batch_id": "{{{{ti.xcom_pull(key="debt_reporting")}}}}", "{i}_debt_reporting_batch_id": "{{{{ti.xcom_pull(key="debt_reporting")}}}}"}}' '''
            ],
            dag=dag,
            timeout=5400,
            check_interval=120,
        )

        portfolio_end_task = DummyOperator(
            task_id=f"portfolio_end_task_{i}",
            dag=dag
        )

        # Wire dependencies INSIDE loop
        start_task >> check_date_task >> start_batch_task >> debt_reporting_tz_models
        debt_reporting_tz_models >> dbt_job_task

        if config.get('send_exception_report', False):
            send_exception_report_task = PythonOperator(
                task_id=f"send_exception_report_{i}",  # unique name
                python_callable=send_exception_report,
                op_kwargs={'portfolio': i},
                dag=dag,
                provide_context=True
            )
            dbt_job_task >> send_exception_report_task >> portfolio_end_task
        else:
            dbt_job_task >> portfolio_end_task

        portfolio_end_task >> end_task
