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
    'datalake-edw-staging-comparison-daily',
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


# get smtplib object using airflow config details:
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


def get_df_keys_cols():

    try:
        # get primary keys from tables
        pk_query = """show primary keys in schema prod_tz.edw_staging;"""
        uk_query = """show unique keys in schema prod_tz.edw_staging;"""
        cols_query = """show columns in schema prod_tz.edw_staging;"""

        engine = create_engine(URL(
            user=sf_secret['snf_user'],
            password=sf_secret['snf_key'],
            account=sf_secret['snf_account'],
            warehouse=sf_secret['warehouse'],
            role='sysadmin',
        ))
        connection = engine.connect()

        df_pk = pd.read_sql(pk_query, connection)
        df_uk = pd.read_sql(uk_query, connection)
        df_cols = pd.read_sql(cols_query, connection)

        df_pk_grouped = df_pk.groupby('table_name').apply(lambda x: x['column_name'].unique()).reset_index()
        df_pk_grouped = pd.DataFrame(df_pk_grouped)
        df_pk_grouped = df_pk_grouped.rename(columns={'table_name': 'table_name', 0: 'pk_keys'})

        df_uk_grouped = df_uk.groupby('table_name').apply(lambda x: x['column_name'].unique()).reset_index()
        df_uk_grouped = pd.DataFrame(df_uk_grouped)
        df_uk_grouped = df_uk_grouped.rename(columns={'table_name': 'table_name', 0: 'uk_keys'})

        df_keys_grouped = df_pk_grouped.merge(df_uk_grouped, how='left', on='table_name')
        df_keys_grouped['pk_keys'] = df_keys_grouped['pk_keys'].fillna('')
        df_keys_grouped['uk_keys'] = df_keys_grouped['uk_keys'].fillna('')
        df_keys_grouped['final_keys'] = [i if str(j) == '' else j for i, j in zip(df_keys_grouped['pk_keys'],
                                                                                  df_keys_grouped['uk_keys'])]
        mask = ((df_cols['column_name'] == 'INSERTDATETIME') | (df_cols['table_name'] == 'UPDATEDATETIME'))
        df_cols = df_cols[~mask]

        df_cols_grouped = df_cols.groupby('table_name').apply(lambda x: x['column_name'].unique()).reset_index()
        df_cols_grouped = pd.DataFrame(df_cols_grouped)
        df_cols_grouped = df_cols_grouped.rename(columns={'table_name': 'table_name', 0: 'columns'})

        mask = ((df_keys_grouped['table_name'] == 'DATABASECHANGELOGLOCK') | (df_keys_grouped['table_name'] == 'DATABASECHANGELOG'))
        df_keys_grouped = df_keys_grouped[~mask]

        mask = ((df_cols_grouped['table_name'] == 'DATABASECHANGELOGLOCK') | (df_cols_grouped['table_name'] == 'DATABASECHANGELOG'))
        df_cols_grouped = df_cols_grouped[~mask]

        df_keys_cols = df_keys_grouped.merge(df_cols_grouped, how='inner', on='table_name')
        df_keys_cols.columns = [x.lower() for x in df_keys_cols.columns]

        print(df_keys_cols)

        connection.close()
        engine.dispose()

        return df_keys_cols

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def query_snowflake():

    # write results to snowflake
    try:

        edw_staging_query = """select * from
                            dev_tz.public.edw_staging_validation_testing
                            where date(insertdatetime) = current_date();"""

        engine = create_engine(URL(
            user=sf_secret['snf_user'],
            password=sf_secret['snf_key'],
            account=sf_secret['snf_account'],
            warehouse=sf_secret['warehouse'],
            role='sysadmin',
        ))
        connection = engine.connect()

        df_edw_ss_diff = pd.read_sql(edw_staging_query, connection)
        df_edw_ss_diff.columns = [x.upper() for x in df_edw_ss_diff.columns]

        print(df_edw_ss_diff.head())

        return df_edw_ss_diff

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def get_df_sample(df_keys_cols, df_edw_ss_diff):

    try:

        df_counts = df_edw_ss_diff.groupby('TABLE_NAME').count().reset_index()
        df_counts = df_counts[['TABLE_NAME', 'INSERTDATETIME']]
        df_counts = df_counts.rename(columns={"INSERTDATETIME": "MISMATCH_COUNTS"})
        df_counts = df_keys_cols.merge(df_counts, how='left', left_on='table_name', right_on='TABLE_NAME')
        df_counts = df_counts.drop('TABLE_NAME', axis=1)
        df_counts = df_counts.rename(columns={"table_name": "TABLE_NAME"})
        df_counts = df_counts[['TABLE_NAME', 'MISMATCH_COUNTS']]
        df_counts = df_counts.fillna(0)
        df_counts['MISMATCH_COUNTS'] = df_counts['MISMATCH_COUNTS'].astype('Int64')

        df_sample = df_edw_ss_diff.groupby('TABLE_NAME').head(5).reset_index(drop=True)

        return df_sample, df_counts

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def highlight_rows(row):

    if row['MISMATCH_COUNTS'] != 0:
        return ['background-color: yellow'] * len(row)
    else:
        return ['background-color: white'] * len(row)


def apply_style(df_sample, df_counts):

    # style df
    df_sample_f = df_sample.reset_index(drop=True).style.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    df_sample_f = df_sample_f.hide()

    df_counts_f = df_counts.reset_index(drop=True).style.apply(highlight_rows, axis=1).set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    df_counts_f = df_counts_f.hide()

    return df_sample_f, df_counts_f


def send_email():

    try:
        df_keys_cols = get_df_keys_cols()

    except Exception as e:
        print(e)

    try:
        df_edw_ss_diff = query_snowflake()

    except Exception as e:
        print(e)

    try:
        df_sample, df_counts = get_df_sample(df_keys_cols, df_edw_ss_diff)

    except Exception as e:
        print(e)

    try:
        df_sample_f, df_counts_f = apply_style(df_sample, df_counts)

    except Exception as e:
        print(e)

    try:

        # send email
        date_today = date.today()
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        recipients = ['EDA-DataFactory@invitationhomes.com',
                      'EDA-EDW@invitationhomes.com',
                      'EDA-Leadership@invitationhomes.com',
                      'jeff.swerens@invitationhomes.com']
        # recipients = ['mark.mcgarity@invitationhomes.com']

        # create MIME object
        msg = MIMEMultipart('alternative')

        smtp_body = """\
        <html>
        <head></head>
        <body>
        <h3>Daily EDW Staging Comparison</h3>
        <br>
        <h5>Notes</h5>
        <h5>-This is an automated email. See link for more info:
        https://github.com/invitation-homes/datalake-airflow-jobs</h5>
        <br>
        <h4> daily mismatch counts:</h4>
        <br>
        {}
        <br>
        <h4> sample mismatches for each table:</h4>
        <br>
        {}
        <br>
        <h4> for a full list of today's mismatches, please use this query:</h4>
        <br>
        select *
        from dev_tz.public.edw_staging_validation_testing
        where date(insertdatetime) = current_date();
        <br>
        </body>
        </html>
        """.format(df_counts_f.to_html(), df_sample_f.to_html())

        msg['Subject'] = f"Daily EDW Staging Comparison (PROD) - {date_today}"
        msg['X-Priority'] = '2'
        msg['From'] = smtp_from
        msg['To'] = ", ".join(recipients)
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)

        # send mail and close smtplib object connection
        obj.sendmail(to_addrs=recipients,
                     from_addr=smtp_from, msg=msg.as_string())
        obj.quit()
        print('send_email SUCCESS...')

    except Exception as e:
        print(e)


start_comparison = DummyOperator(
    task_id='start_comparison',
    dag=dag
)

comparison_email = PythonOperator(
    task_id='daily_staging_comparison_email',
    python_callable=send_email,
    provide_context=True,
    dag=dag
)

end_comparison = DummyOperator(
    task_id='end_comparison',
    dag=dag
)


start_comparison >> comparison_email >> end_comparison
