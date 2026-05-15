import json
import traceback
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from custom.common.email_alert import email_alert
import paramiko
import os
from stat import S_ISREG
from pathlib import Path
from airflow.models import Variable
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
from io import BytesIO
from airflow.configuration import conf
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import tempfile
import pendulum
import logging
from custom.common.snowflake_audit import snowflake_audit


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'ryan-llc-outbound-property-list',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='0 7 * * 1',
    on_failure_callback=email_alert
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
            f"ryan_llc/outbound/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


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


def generate_property_list():
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    cursor = SnowflakeCursor(params)

    s = snowflake_audit()
    logging.info("connected to snowflake")
    yardi_source_schema = Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")
    try:
        s.start_audit(cursor, 'SP_GETPROPERTYLISTFORRYANLLC', sf_secret['schema'], dag.dag_id, 'copy_data')
        sp_call = "CALL {database}.{schema}.SP_GETPROPERTYLISTFORRYANLLC('{yardi_source_schema}')".format(
            database=sf_secret['database'], schema=sf_secret['schema'], yardi_source_schema=yardi_source_schema)
        cursor.execute(sp_call)
        cursor.close()

        partition_folder = 'run_date=' + datetime.now().strftime('%Y-%m-%d') + '/'
        newfilename = Variable.get('ryan_llc_s3key') + 'listing/' + \
            partition_folder + 'invitation_homes_npl_' + \
            datetime.now().strftime('%Y%m%d')+'.csv'

        rename_ryan_llc_outbound_file(newfilename)
        upload_ryan_llc_outbound_file_to_sftp(newfilename)

    except Exception as e:
        logging.error(e)
        raise e


def connect_to_sftp(hostname, username, password):
    transport = paramiko.Transport((hostname, 22))
    transport.connect(username=username, password=password)
    sftp = paramiko.SFTPClient.from_transport(transport)
    return sftp


def transfer_file(s3_bucket, s3_key, sftp, sftp_path):
    with tempfile.TemporaryFile() as tempf:
        s3 = boto3.client('s3')
        tempf = BytesIO()
        s3.download_fileobj(Variable.get("edw_s3_bucket"), s3_key, tempf)
        tempf.seek(0)
        sftp.putfo(tempf, sftp_path)


def rename_ryan_llc_outbound_file(newfilename):
    try:
        # connect to s3 bucket
        s3_bucket = Variable.get("ryan_llc_s3_bucket")

        logging.info("Connected to S3...")

        bucket = s3_bucket
        key = Variable.get('ryan_llc_s3key') + 'property_list.csv'

        s3_client = _get_boto_client('s3')

        # Copying the original file to a newfile name
        copy_source = {'Bucket': bucket, 'Key': key}
        s3_client.copy_object(CopySource=copy_source, Bucket=bucket, Key=newfilename)
        logging.info("Copied the original file to a new file and name...")

        # Deleting the orignal file
        s3_client.delete_object(Bucket=bucket, Key=key)
        logging.info("Deleted the original file...")

    except Exception as e:
        logging.info(e)


def upload_ryan_llc_outbound_file_to_sftp(newfilename):

    try:
        env = Variable.get('env')
        s3_bucket = Variable.get("ryan_llc_s3_bucket")
        bucket = s3_bucket
        logging.info("In the SFTP function...")

        # Fetch FTP credentials from SSM
        ryan_llc_account = _get_ssm_value('/ryan/sftp_host')
        ryan_llc_user = _get_ssm_value('/ryan/sftp_username')
        ryan_llc_password = _get_ssm_value('/ryan/sftp_password')

        sftp = connect_to_sftp(ryan_llc_account, ryan_llc_user, ryan_llc_password)
        logging.info("Ryan LLC FTP Connection established successfully...")

        # Archive previous files before the latest ftp
        if env.upper() in ["DEV", "QA"]:
            source_path = '/InvhToRyan/Dev/'
            archive_path = '/InvhToRyan/Dev/Archive/'
        elif env.upper() == "PROD":
            source_path = '/InvhToRyan/Prod/'
            archive_path = '/InvhToRyan/Prod/Archive/'

        folder_name = 'Archive'  # Check if the archive folder exists, if not, create it
        if folder_name not in sftp.listdir(source_path):
            sftp.mkdir(os.path.join(source_path, folder_name))

        files = sftp.listdir_attr(source_path)  # List files in the source directory

        for file in files:
            current_filename = file.filename
            if S_ISREG(file.st_mode) and Path(current_filename).suffix == '.csv':
                source_file = os.path.join(source_path, current_filename)
                archive_file = os.path.join(archive_path, current_filename)
                sftp.rename(source_file, archive_file)

        logging.info(f"FTPed file from S3 bucket is: {newfilename}")

        # Transfer file to RYAN LLC FTP
        ftppath = source_path + 'invitation_homes_npl_' + datetime.now().strftime('%Y%m%d')+'.csv'
        logging.info(f"FTPed file to SFTP location is: {ftppath}")

        transfer_file(bucket, newfilename, sftp, ftppath)
        logging.info("Successfully FTPd the file to RYAN LLC.")

        sftp.close()

        # Send Success email
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
        environment = env.upper()
        msg = MIMEMultipart('alternative')
        smtp_body = """\
        <html>
        <head></head>
        <body>
        <p>The weekly IH Property list has been uploaded to the Ryan LLC FTP successfully.</p>
        <br>
        </body>
        </html>
        """
        msg['Subject'] = f"RYAN LLC outbound file FTP {environment}"
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)
        # send mail and close smtplib object connection
        obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
        obj.quit()

    except Exception as e:
        logging.info(e)


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

generate_property_list = PythonOperator(
    task_id='generate_property_list',
    python_callable=generate_property_list,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow
start_extract >> generate_property_list >> end_extraction
