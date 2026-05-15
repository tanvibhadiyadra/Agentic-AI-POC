import logging
import smtplib
from datetime import date
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert, email_on_success
from airflow.models import Variable
from pandas import DataFrame
import pandas as pd
from custom.common.snowflake_audit import snowflake_audit
from io import StringIO
import pendulum
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2024, 3, 26, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    'edw-duplicate-pk-checks',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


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
    # today's date
    date1 = date.today()
    filename = "duplicate_pk_check_" + date1.strftime("%Y_%m_%d") + ".csv"
    logging.info("Mail Sending function has started")
    obj = _get_smtp_obj()
    alert_to = Variable.get("EDW_ALERT_EMAIL")
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    env = Variable.get("env")
    env_val = env.upper()
    # create MIME object
    msg = MIMEMultipart()

    smtp_body = """
        <html>
        <head></head>
        <body>
        <p>Hi Team,</p>
        <p>Please find the excel attached with the details of the duplicates found in the tables today.</p>
        </body>
        </html>
        """.format()

    msg['From'] = smtp_from
    msg['Subject'] = f"Alert: Duplicate records found in tables today in {env_val}"
    mime_body = MIMEText(smtp_body, 'html')
    msg.attach(mime_body)
    textstream = StringIO()
    audit_data.to_csv(textstream, index=False)
    msg.attach(MIMEApplication(textstream.getvalue(), Name=filename))

    logging.info("Sending the email")
    # send mail and close smtplib object connection
    obj.sendmail(to_addrs=alert_to, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()
    logging.info("Mail Sent")


def duplicate_pk_checks():
    '''This function checks the duplicates and logs them into a table.'''
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    env = Variable.get("env")
    if env.upper() in ["DEV", "QA"]:
        warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'
    snowflake_config = {
        'dev': {'database': 'DEV_TZ'},
        'qa': {'database': 'QA_TZ'},
        'prod': {'database': 'PROD_TZ'}
    }[env.lower()]
    role = f"SVC_{env.upper()}_ETL_ROLE"
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': warehouse,
              'database': snowflake_config['database'],
              'schema': 'EDW_STAGING',
              'snowflake_role': role
              }

    snowflake_audit()
    audit_cur = SnowflakeCursor(params)
    audit_cur.execute('CALL EDW.SP_CHECK_DUPLICATE_PK()')
    rows = audit_cur.fetchall()
    columns = [col[0] for col in audit_cur.description()]

    df = pd.DataFrame(rows, columns=columns)

    logging.info("\n%s", df.to_string(index=False))

    audit_cur.execute('SELECT TABLE_NAME, DUPLICATE_KEYS FROM EDW.DUPLICATES_PK_LOGS \
                      WHERE CAST(CREATED_DATETIME AS DATE) = CAST(GETDATE() AS DATE)')
    pd.set_option('display.max_colwidth', 0)
    audit_data = DataFrame(audit_cur.fetchall(), columns=[
        i[0] for i in audit_cur.description()])
    audit_cur.close()
    if len(audit_data) > 0:
        send_email(audit_data)
        logging.info("Mail Sending is trigerred")
    else:
        logging.info("No duplicate records found for today")


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

duplicate_pk_checks = PythonOperator(
    task_id='duplicate_pk_checks',
    python_callable=duplicate_pk_checks,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow:
start_extract >> duplicate_pk_checks >> end_extraction
