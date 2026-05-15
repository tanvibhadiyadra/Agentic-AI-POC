import logging
import smtplib
from datetime import date, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import boto3
import pandas as pd
from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.email_alert import email_alert
from snowflake.sqlalchemy import URL
from sqlalchemy import create_engine
import pendulum

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 5, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 2,
    'max_active_runs': 1,
}

dag = DAG(
    'datalake-edw-wid-daily',
    default_args=default_args,
    catchup=False,
    schedule_interval='10 14 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=20)
)


# get boto3 client for required service
def _get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    client = _get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
    return value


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


def get_snowflake_info(ssm_client):

    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')
    snf_acc_param = ssm_client.get_parameter(
        Name='/users/snowflake/account',
        WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')
    snf_user_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/user',
        WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')
    snf_key_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/password',
        WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}
    env_var['warehouse'] = 'AWS_WH'
    return env_var


session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')
sf_secret = get_snowflake_info(client)
params = {'snowflake_user': sf_secret['snf_user'],
          'password': sf_secret['snf_key'],
          'account': sf_secret['snf_account'],
          'warehouse': sf_secret['warehouse'],
          'snowflake_role': 'sysadmin'}
env = sf_secret['env']
session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')

snf_audit = snowflake_audit()


def query_snowflake():

    # write results to snowflake
    try:

        edw_counts_query = """select * from
                            dev_tz.public.edw_validation_wid_counts
                            where date(insertdatetime) = current_date();"""

        edw_mismatch_query = """select * from
                            dev_tz.public.edw_validation_wid_mismatch
                            where date(insertdatetime) = current_date();"""

        engine = create_engine(URL(
            user=sf_secret['snf_user'],
            password=sf_secret['snf_key'],
            account=sf_secret['snf_account'],
            warehouse=sf_secret['warehouse'],
            role='sysadmin',
        ))
        connection = engine.connect()

        df_edw_wid_counts = pd.read_sql(edw_counts_query, connection)
        df_edw_wid_counts.columns = [x.upper() for x in df_edw_wid_counts.columns]

        df_edw_wid_mismatch = pd.read_sql(edw_mismatch_query, connection)
        df_edw_wid_mismatch.columns = [x.upper() for x in df_edw_wid_mismatch.columns]

        return df_edw_wid_counts, df_edw_wid_mismatch

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def highlight_rows_counts(row):

    if (((row['WID_NULL_COUNT'] != 0) & (pd.notna(row['WID_NULL_COUNT']))) | ((row['WID_DUPLICATE_COUNT'] != 0) & (pd.notna(row['WID_DUPLICATE_COUNT'])))):
        return ['background-color: yellow'] * len(row)
    else:
        return ['background-color: white'] * len(row)


def highlight_rows_mismatch(row):

    if ((row['WID_FACT_NOT_DIM_COUNT'] != 0) & (pd.notna(row['WID_FACT_NOT_DIM_COUNT']))):
        return ['background-color: yellow'] * len(row)
    else:
        return ['background-color: white'] * len(row)


def apply_style(df_wid_counts, df_wid_fact_dim_mismatch):

    # style df
    df_counts_f = df_wid_counts.reset_index(drop=True).style.apply(highlight_rows_counts, axis=1).set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    df_counts_f = df_counts_f.hide()

    df_mismatch_f = df_wid_fact_dim_mismatch.reset_index(drop=True).style.apply(highlight_rows_mismatch, axis=1).set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    df_mismatch_f = df_mismatch_f.hide()

    return df_counts_f, df_mismatch_f


def send_email():

    try:

        # get data
        df_wid_counts, df_wid_fact_dim_mismatch = query_snowflake()
        print('df_edw_wid_counts, df_edw_wid_mismatch SUCCESS...')

    except Exception as e:
        print(e)

    try:
        # apply styles and highlights
        df_wid_counts_f, df_wid_fact_dim_mismatch_f = apply_style(df_wid_counts, df_wid_fact_dim_mismatch)
        print('df_wid_counts_f, df_wid_fact_dim_mismatch_f SUCCESS...')

    except Exception as e:
        print(e)

    try:

        # send email
        date_today = date.today()
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        recipients = ['EDA-DataFactory@invitationhomes.com', 'EDA-EDW@invitationhomes.com',
                      'EDA-Leadership@invitationhomes.com', 'jeff.swerens@invitationhomes.com']

        # create MIME object
        msg = MIMEMultipart('alternative')

        print('email body...')
        smtp_body = """\
        <html>
        <head></head>
        <body>
        <h3>Daily EDW WID Validation</h3>
        <br>
        <h5>Notes:</h5>
        <h5>-This is an automated email. See link to Github for more info:
        https://github.com/invitation-homes/datalake-airflow-jobs</h5>
        <h5>-All tables below are written to Snowflake here: DEV_TZ.PUBLIC</h5>
        <br>
        <h4> Check EDW WID nulls and duplicates:</h4>
        <br>
        {}
        <br>
        <h4> Check EDW WID fact vs. dim mismatches:</h4>
        <br>
        {}
        <br>
        <h4> for a full list of today's null/duplicate counts, please use this query:</h4>
        <br>
        select *
        from dev_tz.public.edw_validation_wid_counts
        where date(INSERTDATETIME) = current_date()
        <br>
        <h4> for a full list of today's mismatch counts, please use this query:</h4>
        <br>
        select *
        from dev_tz.public.edw_validation_wid_mismatch
        where date(INSERTDATETIME) = current_date()
        <br>
        </body>
        </html>
        """.format(df_wid_counts_f.to_html(), df_wid_fact_dim_mismatch_f.to_html())

        msg['Subject'] = f"Daily EDW WID Validation (PROD) - {date_today}"
        msg['X-Priority'] = '2'
        msg['From'] = smtp_from
        msg['To'] = ", ".join(recipients)
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)

        # send mail and close smtplib object connection
        print('sending email...')
        obj.sendmail(to_addrs=recipients, from_addr=smtp_from, msg=msg.as_string())
        obj.quit()
        print('send email SUCCESS...')

    except Exception as e:
        print(e)


start_check = DummyOperator(
    task_id='start_check',
    dag=dag
)

send_email = PythonOperator(
    task_id='send_email',
    python_callable=send_email,
    provide_context=True,
    dag=dag
)

end_check = DummyOperator(
    task_id='end_check',
    dag=dag
)

start_check >> send_email >> end_check
