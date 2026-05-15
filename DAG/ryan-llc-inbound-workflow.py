from airflow import DAG
from airflow.operators.python_operator import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.utils.trigger_rule import TriggerRule
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
import boto3
from airflow.configuration import conf
import logging
from custom.common.email_alert import email_alert
from datetime import date, timedelta, datetime
from custom.common.batch import new_batch
import traceback
import smtplib
import json
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
from pytz import timezone
import paramiko
import os
from stat import S_ISREG
from pathlib import Path
from io import StringIO
from pandas import DataFrame
import pandas as pd
import pendulum


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': pendulum.now("America/Chicago").subtract(days=1),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    'ryan-llc-inbound-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 7 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert,
    params={
        'ryan_llc': f'''{{
            "id": "ryan_llc",
            "start_window": null,
            "end_window": null,
            "window": 1,
            "run_date": \"{date.today().strftime('%Y-%m-%d')}\"
        }}'''}
)


def connect_to_sftp(hostname, username, password):
    try:
        transport = paramiko.Transport((hostname, 22))
        transport.connect(username=username, password=password)
        return paramiko.SFTPClient.from_transport(transport)
    except Exception as e:
        logging.error(f"Error in connecting to SFTP: {e}")
        return None


def check_if_file_exists():
    ssm_client = aws_utility.create_client('ssm')
    host = aws_utility.get_param_value(ssm_client, "/ryan/sftp_host")
    # env = aws_utility.get_param_value(ssm_client, 'env')
    ryan_llc_sftp_env = Variable.get("ryan_llc_sftp_env")
    sftp_username = aws_utility.get_param_value(ssm_client, "/ryan/sftp_username")
    sftp_password = aws_utility.get_param_value(ssm_client, "/ryan/sftp_password")
    rootdir = ""
    source_path = f'/RyanToInvh/{ryan_llc_sftp_env}'
    appeal_file_exists = 0
    forecast_file_exists = 0

    # Create an SFTP client
    with connect_to_sftp(host, sftp_username, sftp_password) as sftp:

        # change to a subdirectory if required
        sftp.chdir(rootdir + source_path)

        for entry in sftp.listdir_attr(""):
            logging.info('Entry listing')
            # we have a regular file, not a folder
            if S_ISREG(entry.st_mode):
                if Path(entry.filename).suffix == '.txt':
                    logging.info(entry.filename)
                    if 'appeal' in entry.filename:
                        appeal_file_exists = 1
                    if 'forecast' in entry.filename:
                        forecast_file_exists = 1

    # check if the data for current month exists in snowflake
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    env = sf_secret['env']
    snowflake_cur = SnowflakeCursor(params)
    task_id = 'Ryan_LLC_Workflow'
    env_value = Variable.get("env")
    db = env_value.upper() + '_RCZ'
    s = snowflake_audit()
    s.start_audit(snowflake_cur, 'ryan_llc', sf_secret['schema'], dag.dag_id, task_id)
    get_batch_sql = f"""SELECT RECORDCOUNT, FILETYPE FROM (
                        SELECT COUNT(1) AS RECORDCOUNT, 'FORECAST' AS FILETYPE
                        FROM {db}.RYAN_LLC.TAX_FORECAST WHERE FORECAST_MONTH = MONTH(CURRENT_DATE())
                        AND LOAD_YEAR = YEAR(CURRENT_DATE())
                        UNION
                        SELECT COUNT(1) AS RECORDCOUNT, 'APPEAL' AS FILETYPE
                        FROM {db}.RYAN_LLC.TAX_APPEAL WHERE MONTH = MONTH(CURRENT_DATE()) AND
                        LOAD_YEAR = YEAR(CURRENT_DATE())
                    )"""
    logging.info(get_batch_sql)
    snowflake_cur.execute(get_batch_sql)
    df = DataFrame(snowflake_cur.fetchall(), columns=[
        i[0] for i in snowflake_cur.description()])
    logging.info(str(len(df)))
    df = df[(df.RECORDCOUNT == 0)]

    logging.info(appeal_file_exists)
    logging.info(forecast_file_exists)

    # if there are no files on the sftp
    if appeal_file_exists == 0 and forecast_file_exists == 0:
        if 0 in df['RECORDCOUNT'].values:
            logging.info('Inside the Record Count Check')
            if int(date.today().day) == int(Variable.get('ryan_llc_file_exist_threshold_day')):
                logging.info(int(date.today().day))
                logging.info(Variable.get('ryan_llc_file_exist_threshold_day'))
                obj = _get_smtp_obj()
                alert_to = Variable.get("ryan_llc_missing_file_dl", deserialize_json=True)
                smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                env = env.upper()
                # create MIME object
                msg = MIMEMultipart()

                smtp_body = """
                    <html>
                    <head></head>
                    <body>
                    <p>Hello Team,</p>
                    <p>The Ryan Files have not arrived for this month. Please upload them at the earliest.</p>
                    </body>
                    </html>
                    """.format()

                msg['From'] = smtp_from
                msg['Subject'] = f"Ryan_LLC Files Unavailable on SFTP in {env}"
                mime_body = MIMEText(smtp_body, 'html')
                msg.attach(mime_body)
                obj.sendmail(to_addrs=alert_to, from_addr=smtp_from, msg=msg.as_string())
                obj.quit()
    elif appeal_file_exists == 1 and forecast_file_exists == 1:
        return ['ryan_llc_appeal_batch', 'ryan_llc_forecast_batch']
    else:
        logging.info(str(len(df)))
        if 0 in df['RECORDCOUNT'].values:
            if int(date.today().day) == int(Variable.get('ryan_llc_file_exist_threshold_day')):
                missing_file = ''
                if appeal_file_exists == 0 and 'APPEAL' in df['FILETYPE'].values:
                    missing_file = 'Appeal'
                elif forecast_file_exists == 0 and 'FORECAST' in df['FILETYPE'].values:
                    missing_file = 'Forecast'
                logging.info(missing_file)
                logging.info(str(df['FILETYPE'].values))
                obj = _get_smtp_obj()
                alert_to = Variable.get("ryan_llc_missing_file_dl", deserialize_json=True)
                smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                env = env.upper()
                # create MIME object
                msg = MIMEMultipart()

                smtp_body = """
                    <html>
                    <head></head>
                    <body>
                    <p>Hello Team,</p>
                    <p>The {missing_file} Ryan Files have not arrived for this month. Please upload them at the earliest.</p>
                    </body>
                    </html>
                    """.format(missing_file=missing_file)

                msg['From'] = smtp_from
                msg['Subject'] = f"Ryan_LLC {missing_file} Files Unavailable on SFTP in {env}"
                mime_body = MIMEText(smtp_body, 'html')
                msg.attach(mime_body)
                obj.sendmail(to_addrs=alert_to, from_addr=smtp_from, msg=msg.as_string())
                obj.quit()

        if appeal_file_exists == 1:
            return 'ryan_llc_appeal_batch'
        if forecast_file_exists == 1:
            return 'ryan_llc_forecast_batch'


def get_snowflake_info():
    logging.info('Getting env info')
    ssm_client = aws_utility.create_client('ssm')
    env_value = Variable.get("env")
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    snf_acc_value = ssm_params.get('/users/snowflake/account')
    snf_user_value = ssm_params.get('/users/snowflake/account/user')

    env_var = {'env': env_value,
               'snf_account': snf_acc_value,
               'snf_user': snf_user_value}

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"

    env_var['schema'] = 'RYAN_LLC'
    if env_value == 'qa':
        env_var['database'] = 'QA_RZ'
    elif env_value == 'prod':
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'

    return env_var


def handle_error(context):
    env = Variable.get('env')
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
            f"ryan_llc/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    file_type = kwargs['file_type']
    logging.info(file_type)
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, file_type)
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch(file_type, start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key=file_type, value=batch.get('batch_id'))


def sftp_to_s3_ingestion_glue_job(**kwargs):
    env = Variable.get('env')
    account_id = Variable.get("account_id")
    file_type = kwargs['file_type']
    ryan_llc_sftp_env = Variable.get("ryan_llc_sftp_env")
    source_path = f'/RyanToInvh/{ryan_llc_sftp_env}'
    # Get information about the AWS account
    sftp_to_s3_ingestion_glue_job_appeals = GlueJobOperator(
        task_id='sftp_to_s3_ingestion_glue_job_ryan_llc',
        job_name=f'sftp-to-s3-download-{env}-invh',
        script_args={
            "--TASK_ID": 'sftp_to_s3_ingestion_glue_job_for_ryan_llc',
            "--DAG_ID": dag.dag_id,
            "--get_latest_file": '1',
            "--config_file_path": f'datalake-jobs-code-{env}-us-east-1-{account_id}-invh/dna-datalake-glue/ryan_llc/ryan_llc_config.json',
            "--source": file_type,
            "--sftp_folder": source_path
        },
        dag=dag, on_failure_callback=handle_error
    )
    sftp_to_s3_ingestion_glue_job_appeals.execute(kwargs)


def load_appeal_data_to_snowflake(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    file_type = kwargs['file_type']
    logging.info(file_type)
    snowflake_cur = SnowflakeCursor(params)
    batch_id = kwargs['ti'].xcom_pull(key=file_type)
    load_year = datetime.now().year
    task_id = file_type + '_workflow'
    s = snowflake_audit()
    s.start_audit(snowflake_cur, 'ryan_llc', sf_secret['schema'], dag.dag_id, task_id)
    get_batch_sql = "COPY INTO RYAN_LLC.TAX_APPEAL from (SELECT T.$21 AS TAX_YEAR, T.$16 AS SITE_NUMBER, \
        T.$26 AS ASSESSORS, T.$10  AS ORIGINAL_FMV,T.$9  AS FMV,T.$11  AS ORIGINAL_AV, \
        T.$8  AS CURRENT_AV, T.$20  AS RYAN_TARGET_VALUE, T.$5  AS APPEAL_SAVINGS, T.$22  AS UNDER_APPEAL, \
        T.$19  AS SITE_STATUS, T.$3  AS APPEAL_OUTCOME, T.$23  AS APPEAL_CLOSED, T.$24  AS REVISION_APPEALED, \
        T.$25  AS REVISION_OUTCOME, T.$4  AS APPEAL_RESOLUTION, T.$2  AS APPEAL_COMMENT, T.$6  AS APPEAL_STATUS, \
        T.$7 AS APPEAL_YEAR, T.$1 AS MONTH, T.$12 AS PARCEL_ACCT_NUM, T.$13 AS SITE_ACQUIRED_DATE, \
        T.$14 AS SITE_ACQUIRED_PRICE, T.$15 AS SITE_NAME, T.$17 AS SITE_PROPERTY_ID, T.$18 AS SITE_STATE, \
        '{batch_id}' AS BATCH_ID, CURRENT_TIMESTAMP as ETL_INSERTED_TIMESTAMP, {load_year} AS LOAD_YEAR \
        FROM @STG_RYAN_LLC/inbound/appeal/listing/ (file_format => 'TXT_FILE_FORMAT' , \
        pattern=>'.*ryan_appeal.*[.]txt') T ) ".format(batch_id=batch_id, load_year=load_year)
    logging.info(get_batch_sql)
    snowflake_cur.execute(get_batch_sql)
    resultset = snowflake_cur.fetchall()
    s.end_success_audit(resultset)
    logging.info(resultset)


def load_forecast_data_to_snowflake(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    snowflake_cur = SnowflakeCursor(params)
    file_type = kwargs['file_type']
    batch_id = kwargs['ti'].xcom_pull(key=file_type)
    logging.info(batch_id)
    load_year = datetime.now().year
    task_id = file_type + '_workflow'
    s = snowflake_audit()
    s.start_audit(snowflake_cur, 'ryan_llc', sf_secret['schema'], dag.dag_id, task_id)
    get_batch_sql = "COPY INTO RYAN_LLC.TAX_FORECAST from (SELECT T.$1 AS TAX_YEAR, T.$2 AS FORECAST_MONTH, \
        T.$3 AS SITE_YARDI_ID, T.$4 AS SITE_NAME, T.$5 AS PARCEL_ACCT_NUM, T.$6 AS ASSESSORS, T.$7 AS SITE_STATE, \
        T.$8 AS SITE_ZIP, T.$9 AS PY_FMV, T.$10 AS PY_FMV_ACTUAL, T.$11 AS PY_TB_ACTUAL, T.$12 AS PY_TAX, \
        T.$13 AS CY_BUDGET_FMV, T.$14 AS CY_BUDGET_EFF_RATE, T.$15 AS CY_BUDGET_TAX_ADJ, T.$16 AS PRIOR_MONTH_FMV, \
        T.$17 AS PRIOR_MONTH_CAP_FMV, T.$18 AS PRIOR_MONTH_AV, T.$19 AS PRIOR_MONTH_FMV_ACTUAL, \
        T.$20 AS PRIOR_MONTH_TB_ACTUAL, T.$21 AS PRIOR_MONTH_EFF_RATE, T.$22 AS PRIOR_MONTH_TAX_ADJ, \
        T.$23 AS CURRENT_MONTH_LAND, T.$24 AS CURRENT_MONTH_IMPROVEMENTS, T.$25 AS CURRENT_MONTH_FMV, \
        T.$26 AS CURRENT_MONTH_CAP_FMV, T.$27 AS CURRENT_MONTH_AV, T.$28 AS CURRENT_MONTH_FMV_ACTUAL, \
        T.$29 AS CURRENT_MONTH_TB_ACTUAL, T.$30 AS CURRENT_MONTH_EFF_RATE, T.$31 AS CURRENT_MONTH_AV_TAX, \
        T.$32 AS CURRENT_MONTH_NAV, T.$33 AS CURRENT_MONTH_PENALTY, T.$34 AS CURRENT_MONTH_INTEREST, \
        T.$35 AS CURRENT_MONTH_EXEMPTION, T.$36 AS CURRENT_MONTH_DISCOUNT, T.$37 AS CURRENT_MONTH_TAX_ADJ, \
        '{batch_id}' AS BATCH_ID, CURRENT_TIMESTAMP as ETL_INSERTED_TIMESTAMP, {load_year} AS LOAD_YEAR\
        from @STG_RYAN_LLC/inbound/forecast/listing/(file_format => 'TXT_FILE_FORMAT' , \
        pattern=>'.*ryan_forecast.*[.]txt') T ) ".format(batch_id=batch_id, load_year=load_year)
    logging.info(get_batch_sql)
    snowflake_cur.execute(get_batch_sql)
    resultset = snowflake_cur.fetchall()
    s.end_success_audit(resultset)
    logging.info(resultset)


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


def send_email(audit_data, send_success_email, file_type):
    '''This function helps in sending mail for the duplicates found.'''
    todays_date = date.today()
    date_formatted = todays_date.strftime("%Y_%d_%m")
    if send_success_email == 0:
        filename = file_type + "_DATA_ISSUES_" + date_formatted + ".csv"
        message = f'Please find the excel attached with the details of issues found in {file_type} file today.'
    else:
        message = f'No issues found in {file_type} file today. All records processed successfully!'

    obj = _get_smtp_obj()
    alert_to = Variable.get("ryan_llc_exceptions_dl", deserialize_json=True)
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    env = Variable.get('env').upper()
    subject = f'Ryan_LLC {file_type} File Status in {env} for {date_formatted}.'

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

    if send_success_email == 0:
        textstream = StringIO()
        audit_data.to_csv(textstream, index=False)
        msg.attach(MIMEApplication(textstream.getvalue(), Name=filename))

    obj.sendmail(to_addrs=alert_to, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()
    logging.info("Mail Sent")


def send_exception_report(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    env = sf_secret['env']
    file_type = kwargs['file_type']
    batch_id = kwargs['ti'].xcom_pull(key=file_type)
    logging.info(batch_id)
    snowflake_cur = SnowflakeCursor(params)
    filetype = file_type.split('_')[2].strip()
    if filetype == 'APPEAL':
        col_list = 'DESCRIPTION, TAX_YEAR, YARDI_PROPERTY_CODE, ASSESSORS, ORIGINAL_FMV, \
            CURRENT_FMV, ORIGINAL_AV, CURRENT_AV, RYAN_TARGET_VALUE, APPEAL_SAVINGS, UNDER_APPEAL, \
            SITE_STATUS, APPEAL_OUTCOME, APPEAL_CLOSED, REVISION_APPEALED, REVISION_OUTCOME, \
            APPEAL_RESOLUTION, APPEAL_COMMENT, APPEAL_STATUS, APPEAL_YEAR, MONTH, PARCEL_ACCT_NUM, \
            SITE_ACQUIRED_DATE, SITE_ACQUIRED_PRICE, SITE_NAME, SITE_PROPERTY_ID, SITE_STATE'
    else:
        col_list = 'DESCRIPTION, TAX_YEAR, FORECAST_MONTH, YARDI_PROPERTY_CODE, PARCEL_ACCT_NUM, \
            PY_FMV, PY_TAX, CY_BUDGET_FMV, CY_BUDGET_EFF_RATE, CY_BUDGET_TAX_ADJ, PRIOR_MONTH_FMV, \
            PRIOR_MONTH_CAP_FMV, PRIOR_MONTH_AV, PRIOR_MONTH_TAX_ADJ, CURRENT_MONTH_LAND, \
            CURRENT_MONTH_IMPROVEMENTS, CURRENT_MONTH_FMV, CURRENT_MONTH_CAP_FMV, CURRENT_MONTH_AV, \
            CURRENT_MONTH_EFF_RATE, CURRENT_MONTH_AV_TAX, CURRENT_MONTH_NAV, CURRENT_MONTH_PENALTY, \
            CURRENT_MONTH_INTEREST, CURRENT_MONTH_EXEMPTION, CURRENT_MONTH_DISCOUNT, \
            CURRENT_MONTH_TAX_ADJ'

    get_batch_sql = f"SELECT {col_list} FROM {env}_RCZ.RYAN_LLC.TAX_{filetype}_EXCEPTIONS WHERE BATCH_ID = '{batch_id}'"
    logging.info(get_batch_sql)
    snowflake_cur.execute(get_batch_sql)
    pd.set_option('display.max_colwidth', 0)
    audit_data = DataFrame(snowflake_cur.fetchall(), columns=[
        i[0] for i in snowflake_cur.description()])

    if len(audit_data) > 0:
        send_email(audit_data, 0, file_type)
        logging.info("Some issues have been found in data, mail sent!")
    else:
        send_email(audit_data, 1, file_type)
        logging.info("No issue records found for today")


def move_files_to_archive():
    ryan_llc_sftp_env = Variable.get("ryan_llc_sftp_env")
    try:
        source_path = f'/RyanToInvh/{ryan_llc_sftp_env}/'
        archive_path = f'/RyanToInvh/{ryan_llc_sftp_env}/Archive/'
        ssm_client = aws_utility.create_client('ssm')
        hostname = aws_utility.get_param_value(ssm_client, '/ryan/sftp_host')
        username = aws_utility.get_param_value(ssm_client, '/ryan/sftp_username')
        password = aws_utility.get_param_value(ssm_client, '/ryan/sftp_password')
        port = 22
        # Initialize the transport object and connect
        transport = paramiko.Transport((hostname, port))
        transport.connect(username=username, password=password)

        # Initialize the SFTP session
        sftp = paramiko.SFTPClient.from_transport(transport)

        # Check if the archive folder exists, if not, create it
        folder_name = 'Archive'
        if folder_name not in sftp.listdir(source_path):
            sftp.mkdir(os.path.join(source_path, folder_name))

        # List files in the source directory
        files = sftp.listdir_attr(source_path)

        for file in files:
            current_filename = file.filename
            if S_ISREG(file.st_mode) and Path(current_filename).suffix == '.txt':
                source_file = os.path.join(source_path, current_filename)
                archive_file = os.path.join(archive_path, current_filename)
                sftp.rename(source_file, archive_file)

        sftp.close()
        transport.close()

    except Exception as e:
        logging.info(f"An error occurred: {e}")
        raise e


start = DummyOperator(
    task_id='start',
    dag=dag
)

check_if_sftp_file_exists = BranchPythonOperator(
    task_id='check_if_file_exists',
    python_callable=check_if_file_exists,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error
)

ryan_llc_appeal_batch = PythonOperator(
    task_id='ryan_llc_appeal_batch',
    python_callable=start_batch,
    op_kwargs={'file_type': 'RYAN_LLC_APPEAL'},
    provide_context=True, dag=dag
)

ryan_llc_forecast_batch = PythonOperator(
    task_id='ryan_llc_forecast_batch',
    python_callable=start_batch,
    op_kwargs={'file_type': 'RYAN_LLC_FORECAST'},
    provide_context=True, dag=dag
)

execute_appeal_dbt_model = DBTOperator(
    task_id='trigger_appeal_dbt_job',
    job_name=f"ryan-llc-job-{Variable.get('env')}-invh",
    steps_override=[
        ''' dbt run --select tag:ryan_llc_appeal --vars '{ "ryan_llc_batch_id": "{{ ti.xcom_pull(key="RYAN_LLC_APPEAL") }}" }' '''
    ], dag=dag, timeout=5400, check_interval=120
)

execute_forecast_dbt_model = DBTOperator(
    task_id='trigger_forecast_dbt_job',
    job_name=f"ryan-llc-job-{Variable.get('env')}-invh",
    steps_override=[
        ''' dbt run --select tag:ryan_llc_forecast --vars '{ "ryan_llc_batch_id": "{{ ti.xcom_pull(key="RYAN_LLC_FORECAST") }}" }' '''
    ], dag=dag, timeout=5400, check_interval=120
)

sftp_to_s3_appeal_download = PythonOperator(
    task_id='sftp_to_s3_appeal_download',
    python_callable=sftp_to_s3_ingestion_glue_job,
    op_kwargs={'file_type': 'appeal'},
    dag=dag,
    on_failure_callback=handle_error
)

sftp_to_s3_forecast_download = PythonOperator(
    task_id='sftp_to_s3_forecast_download',
    python_callable=sftp_to_s3_ingestion_glue_job,
    op_kwargs={'file_type': 'forecast'},
    dag=dag,
    on_failure_callback=handle_error
)

load_appeal_data_to_snowflake = PythonOperator(
    task_id='load_appeal_data_to_snowflake',
    python_callable=load_appeal_data_to_snowflake,
    op_kwargs={'file_type': 'RYAN_LLC_APPEAL'},
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

load_forecast_data_to_snowflake = PythonOperator(
    task_id='load_forecast_data_to_snowflake',
    python_callable=load_forecast_data_to_snowflake,
    op_kwargs={'file_type': 'RYAN_LLC_FORECAST'},
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

move_files_to_archive = PythonOperator(
    task_id='move_files_to_archive',
    python_callable=move_files_to_archive,
    dag=dag, trigger_rule=TriggerRule.ONE_SUCCESS,
    on_failure_callback=handle_error
)

send_appeal_exception_report = PythonOperator(
    task_id='send_appeal_exception_report',
    python_callable=send_exception_report,
    op_kwargs={'file_type': 'RYAN_LLC_APPEAL'},
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

send_forecast_exception_report = PythonOperator(
    task_id='send_forecast_exception_report',
    python_callable=send_exception_report,
    op_kwargs={'file_type': 'RYAN_LLC_FORECAST'},
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

start >> check_if_sftp_file_exists >> [
    ryan_llc_appeal_batch,
    ryan_llc_forecast_batch
]
ryan_llc_appeal_batch >> sftp_to_s3_appeal_download >> load_appeal_data_to_snowflake \
    >> execute_appeal_dbt_model >> send_appeal_exception_report
ryan_llc_forecast_batch >> sftp_to_s3_forecast_download >> load_forecast_data_to_snowflake \
    >> execute_forecast_dbt_model >> send_forecast_exception_report
[
    send_appeal_exception_report,
    send_forecast_exception_report
] >> move_files_to_archive >> end
