from airflow import DAG
from airflow.operators.python_operator import ShortCircuitOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from custom.common.email_alert import email_alert
import paramiko
from airflow.models import Variable
from io import BytesIO
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.configuration import conf
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import tempfile
import pendulum
import logging
from custom.common.snowflake_audit import snowflake_audit
from custom.common.aws_utility import aws_utility


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-adhoc-rmis-monthly',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval=None,
    on_failure_callback=email_alert
)


def is_first_of_month(**kwargs):
    """Returns True only on the 1st of the month, causing downstream to run."""
    logical_date = kwargs.get('logical_date') or kwargs.get('execution_date')
    cst = pendulum.timezone("America/Chicago")
    local_date = logical_date.in_timezone(cst)
    is_first = local_date.day == 1
    if not is_first:
        logging.info(f"Skipping: today is {local_date.date()}, not the 1st")
    else:
        logging.info(f"Today is {local_date.date()}, proceeding with run.")
    return is_first


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    client = aws_utility.create_client('ssm')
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


def rmis_monthly():
    env = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': ssm_params.get('/users/snowflake/account/warehouse'),
              'database': f"{env.upper()}_TZ",
              'schema': 'EDW_STAGING',
              'snowflake_role': f"svc_{env}_etl_role"
              }
    if env.upper() in ["DEV", "QA"]:
        params['warehouse'] = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        params['warehouse'] = 'SVC_EDW_PROD_XS_WAREHOUSE'
    database = params['database']
    schema = params['schema']
    s = snowflake_audit()
    # Creating a Snowflake connection and opening a cursor
    try:
        cursor = SnowflakeCursor(params)
        logging.info("connected to snowflake")
        s.start_audit(cursor, 'SP_GETPROPERTYLISTFORRMIS', params['schema'], dag.dag_id, 'copy_data')
        sp_call = "CALL {database}.{schema}.SP_GETPROPERTYLISTFORRMIS()".format(database=database, schema=schema)
        cursor.execute(sp_call)
        cursor.close()

        rename_rmis_monthly_file()

        ftp_check = Variable.get('edw_rmis_ftp_check')
        if (ftp_check == 'YES'):
            upload_rmis_monthly_to_sftp()

    except Exception as e:
        logging.info(e)


def connect_to_sftp(hostname, username, password):
    transport = paramiko.Transport((hostname, 22))
    transport.connect(username=username, password=password)
    sftp = paramiko.SFTPClient.from_transport(transport)
    return sftp


def transfer_file(s3_bucket, s3_key, sftp, sftp_path):
    with tempfile.TemporaryFile() as tempf:
        s3 = aws_utility.create_client('s3')
        tempf = BytesIO()
        s3.download_fileobj(Variable.get("edw_s3_bucket"), s3_key, tempf)
        tempf.seek(0)
        sftp.putfo(tempf, sftp_path)


def rename_rmis_monthly_file():
    try:
        # connect to s3 bucket
        s3_bucket = Variable.get("edw_s3_bucket")

        logging.info("Connected to S3...")

        bucket = s3_bucket
        key = Variable.get('edw_rmis_s3key') + 'rmis_monthly.csv'

        # Create a new key for the renamed file
        newfilename = Variable.get('edw_rmis_s3key') + 'Location ' + \
            datetime.now().strftime('%m-%d-%Y')+'.csv'
        logging.info(newfilename)

        s3_client = aws_utility.create_client('s3')

        # Copying the original file to a newfile name
        copy_source = {'Bucket': bucket, 'Key': key}
        s3_client.copy_object(CopySource=copy_source, Bucket=bucket, Key=newfilename)
        logging.info("Copied the original file to a new file and name...")

        # Deleting the orignal file
        s3_client.delete_object(Bucket=bucket, Key=key)
        logging.info("Deleted the original file...")

    except Exception as e:
        print(e)


def upload_rmis_monthly_to_sftp():

    try:
        s3_bucket = Variable.get("edw_s3_bucket")
        bucket = s3_bucket

        # Fetch FTP credentials from SSM
        rmis_account = _get_ssm_value('/edw/users/rmis/account')
        rmis_user = _get_ssm_value('/edw/users/rmis/username')
        rmis_password = _get_ssm_value('/edw/users/rmis/password')

        sftp = connect_to_sftp(rmis_account, rmis_user, rmis_password)
        logging.info("RMIS FTP Connection established successfully...")

        # Identify the file to ftped
        newfilename = Variable.get('edw_rmis_s3key') + 'Location ' + \
            datetime.now().strftime('%m-%d-%Y')+'.csv'
        logging.info(f"FTPed file from S3 bucket is: {newfilename}")

        # Transfer file to RMIS FTP
        ftplandingpath = '/Location ' + datetime.now().strftime('%m-%d-%Y')+'.csv'
        logging.info(f"FTPed file to SFTP location is: {ftplandingpath}")

        transfer_file(bucket, newfilename, sftp, ftplandingpath)
        logging.info("Successfully FTPd the file to RMIS.")

        # Send Success email
        env = _get_ssm_value('env')
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
        environment = env.upper()
        msg = MIMEMultipart('alternative')
        smtp_body = """\
        <html>
        <head></head>
        <body>
        <p>Monthly file has been successfully FTPd to RMIS FTP.</p>
        <br>
        </body>
        </html>
        """
        msg['Subject'] = f"RMIS monthly file FTP {environment}"
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)
        # send mail and close smtplib object connection
        obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
        obj.quit()

    except Exception as e:
        print(e)


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

check_first_of_month = ShortCircuitOperator(
    task_id='check_first_of_month',
    python_callable=is_first_of_month,
    provide_context=True,
    dag=dag
)

rmis_monthly = PythonOperator(
    task_id='rmis_monthly',
    python_callable=rmis_monthly,
    provide_context=True,
    dag=dag,
    on_failure_callback=email_alert
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow
start_extract >> check_first_of_month >> rmis_monthly >> end_extraction
