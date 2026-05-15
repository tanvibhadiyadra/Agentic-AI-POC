import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime
import paramiko
from io import BytesIO
from stat import S_ISREG
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert, email_on_success
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from airflow.configuration import conf
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import date
import pendulum
from custom.common.snowflake_audit import snowflake_audit

# Set up logging configuration
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-adhoc-transunion-files-load',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='05 09 * * *',
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


# get boto3 client for required service
def _get_boto_client(service_name):
    logging.info(f'Creating boto3 client for service: {service_name}')
    client = boto3.client(service_name, region_name='us-east-1')
    return client


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    logging.info(f'Retrieving SSM parameter: {name}')
    client = _get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
    return value


def download_file_from_sftp(sftp, remote_filepath, local_buffer):
    logging.info(f'Downloading file {remote_filepath}')
    sftp.getfo(remote_filepath, local_buffer)
    local_buffer.seek(0)


def upload_file_to_s3(s3_client, bucket_name, s3_key, file_buffer):
    logging.info(f'Uploading file to S3: {bucket_name}/{s3_key}')
    s3_client.upload_fileobj(file_buffer, bucket_name, s3_key)


def transunion_files_upload():
    logging.info('Starting TransUnion files upload process')

    # Check if the download_files variable is set to "yes"
    download_files = Variable.get("edw_transunion_flag")
    if download_files.lower() != "yes":
        logging.info('Download flag is set to "no". Skipping file download.')
        return

    s3_client = _get_boto_client('s3')
    S3_BUCKET = Variable.get("edw_s3_bucket")
    username = _get_ssm_value('/edw/users/transunion/username')
    password = _get_ssm_value('/edw/users/transunion/password')
    host = _get_ssm_value('/edw/users/transunion/host')
    port = 22
    logging.info('Download flag is set to "yes". Starting file download.')
    logging.info('Connecting to SFTP server')
    transport = paramiko.Transport((host, port))
    transport.connect(username=username, password=password)

    with paramiko.SFTPClient.from_transport(transport) as sftp:
        sftp.chdir('/FromTU')
        logging.info('Changed directory to /FromTU')

        files = sftp.listdir_attr("")
        logging.info(f'Files in directory: {[entry.filename for entry in files]}')

        # Step 1: Download today's file
        today_pattern = 'InvitationHome_rental_load' + datetime.today().strftime('%Y%m%d')
        for entry in files:
            mode = entry.st_mode

            if S_ISREG(mode):
                f = entry.filename
                if today_pattern in f:
                    logging.info(f'Matching file found for today: {f}')
                    with BytesIO() as data:
                        download_file_from_sftp(sftp, f, data)
                        s3_key = f'edw-adhoc-loads/transunion/{f}'
                        s3_client.upload_fileobj(
                            data,
                            S3_BUCKET,
                            s3_key
                        )

        # Step 2: Download all files
        for entry in files:
            mode = entry.st_mode

            if S_ISREG(mode):
                f = entry.filename
                if today_pattern not in f:  # Skip today's file if already downloaded
                    with BytesIO() as data:
                        download_file_from_sftp(sftp, f, data)
                        s3_key = f'edw-adhoc-loads/transunion/{f}'
                        s3_client.upload_fileobj(
                            data,
                            S3_BUCKET,
                            s3_key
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


def transunion_file_load():
    env = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    if env.upper() in ["DEV", "QA"]:
        warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'

    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': warehouse,
              'database': f"{env.upper()}_TZ",
              'schema': 'EDW_STAGING',
              'snowflake_role': f"svc_{env}_etl_role"
              }
    logging.info(f"Started processing transunion in {env} environment")

    s = snowflake_audit()
    # Creating a Snowflake connection and opening a cursor
    cursor = SnowflakeCursor(params)
    logging.info("Opened Cursor in SNowflake")

    fileexists = 'No'
    bucket = Variable.get('edw_s3_bucket')
    stage_files_s3key = Variable.get('edw_transunion')
    s3_client = _get_boto_client('s3')
    response = s3_client.list_objects_v2(
        Bucket=bucket,
        Prefix=stage_files_s3key+"InvitationHome_rental_load")
    logging.info(response)

    if response["KeyCount"] != 0:
        for file in response["Contents"]:
            pattern = 'InvitationHome_rental_load'
            logging.info(f"pattern is {pattern}")
            filename = file['Key'].split('/')[2]
            logging.info(f"filename is {filename}")
            if pattern in filename:
                logging.info(f"File name with pattern are:{filename}")
                datepartname = filename.split("InvitationHome_rental_load")[1].split(".")[0]
                logging.info(datepartname)
                today = date.today()
                today = today.strftime("%Y%m%d")
                if datepartname == today:
                    fileexists = 'Yes'
                    logging.info(f"Todays Transunion file exists:{fileexists}")
        if fileexists == 'Yes':
            logging.info("Today's Transunion file exists")
            if response["KeyCount"] != 0:
                for file in response["Contents"]:
                    pattern = 'InvitationHome_rental_load'
                    logging.info(f"lpattern is:{pattern} ")
                    filename = file['Key'].split('/')[2]
                    logging.info(f"lfilename is : {filename}")
                    dpf = filename.split("InvitationHome_rental_load")[1].split(".")[0]
                    logging.info("dpf is: {dpf}")
                    logging.info('Loading data into table')
                    s.start_audit(cursor, 'SP_TRANSUNIONFILE_MERGE', 'EDW_STAGING', dag.dag_id, 'insert_data')
                    cursor.execute("CALL {database}.{schema}.SP_TRANSUNIONFILE_MERGE('{dpf}');".format(dpf=dpf, **params))
                    logging.info('File loaded')
                    copy_source = {'Bucket': bucket, 'Key': stage_files_s3key + filename}
                    newfilename = stage_files_s3key+'archive/' + filename
                    logging.info(newfilename)
                    s3_client.copy_object(
                        CopySource=copy_source, Bucket=bucket, Key=newfilename)
                    s3_client.delete_object(
                        Bucket=bucket, Key=stage_files_s3key + filename)
                    logging.info('File archived')
        else:
            logging.info("Today's Transunion file (Invitation Homes) is missing")
            obj = _get_smtp_obj()
            smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
            ALERT_TO = [Variable.get('TRANSUNION_ALERT_EMAIL')] + [Variable.get('EDW_ALERT_EMAIL')]
            environment = env.upper()
            msg = MIMEMultipart('alternative')
            smtp_body = """\
            <html>
            <head></head>
            <body>
            <p>Today's Transunion file (Invitation Homes) is missing - {0}. Please contact EDA-EDW@invitationhomes.com when these file(s) are available.</p>
            <br>
            </body>
            </html>
            """.format(datetime.today().strftime('%Y-%m-%d'))
            msg['Subject'] = f"""Today's Transunion file (Invitation Homes) is missing in {environment}"""
            msg['From'] = smtp_from
            mime_body = MIMEText(smtp_body, 'html')
            msg.attach(mime_body)
            # send mail and close smtplib object connection
            obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
            obj.quit()
    else:
        logging.info("TransUnion files are not received")
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        ALERT_TO = [Variable.get('TRANSUNION_ALERT_EMAIL')] + [Variable.get('EDW_ALERT_EMAIL')]
        environment = env.upper()
        msg = MIMEMultipart('alternative')
        smtp_body = """\
        <html>
        <head></head>
        <body>
        <p>Transunion files are not received for today - {0}. Please contact EDA-EDW@invitationhomes.com when these file(s) are available.</p>
        <br>
        </body>
        </html>
        """.format(datetime.today().strftime('%Y-%m-%d'))
        msg['Subject'] = f"""Transunion files are not received for today in {environment}"""
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)
        # send mail and close smtplib object connection
        obj.sendmail(to_addrs=ALERT_TO,
                     from_addr=smtp_from, msg=msg.as_string())
        obj.quit()


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

transunion_files_download = PythonOperator(
    task_id='transunion_files_upload',
    python_callable=transunion_files_upload,
    provide_context=True,
    dag=dag
)

transunion_file_load = PythonOperator(
    task_id='transunion_file_load',
    python_callable=transunion_file_load,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow:
start_extract >> transunion_files_download >> transunion_file_load >> end_extraction
