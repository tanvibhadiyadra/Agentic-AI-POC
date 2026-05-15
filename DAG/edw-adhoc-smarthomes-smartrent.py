import logging
import boto3
import paramiko
import smtplib
import pendulum
import airflow.settings
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from io import BytesIO
from stat import S_ISREG
from pathlib import Path
from datetime import datetime
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable, DagModel
from airflow.configuration import conf
from custom.common.email_alert import email_alert, email_on_success
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from custom.common.aws_utility import aws_utility

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 1, 25, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

# This dag uses 2 values coming from parameter store ('/edw/users/smartrentsftp/username', '/edw/users/smartrentsftp/password')
# and 3 airflow variables 'edw_s3_bucket', 'edw_smartrent', "EDW_ALERT_EMAIL", "EDW_BI_ALERT_EMAIL"

dag = DAG(
    'edw-adhoc-smarthomes-smartrent',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='30 8 * * *',
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


# Get the boto3 client object
def get_boto_client(service_name):
    try:
        return boto3.client(service_name, region_name='us-east-1')
    except Exception as e:
        logging.error(f"Error in getting boto3 client: {e}")
        return None


# Get decrypt value of mentioned parameter store
def get_ssm_value(name):
    try:
        client = get_boto_client('ssm')
        resource = client.get_parameter(Name=name, WithDecryption=True)
        return resource['Parameter']['Value']
    except Exception as e:
        logging.error(f"Error in getting SSM value: {e}")
        return None


def get_snowflake_info(ssm_client):
    try:
        logging.info('Getting env info and snowflake variables')
        ssm_client = aws_utility.create_client('ssm')
        env = Variable.get("env")

        ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
        account = ssm_params.get('/users/snowflake/account')
        user = ssm_params.get('/users/snowflake/account/user')

        env_var = {'env': env, 'snf_account': account,
                   'snf_user': user, 'snf_schema': 'EDW_STAGING'}

        if env.upper() in ["DEV", "QA"]:
            env_var['snf_warehouse'] = 'SVC_EDW_XS_WAREHOUSE'
        elif env.upper() == "PROD":
            env_var['snf_warehouse'] = 'SVC_EDW_PROD_XS_WAREHOUSE'
        env_var['snf_role'] = f"SVC_{env.upper()}_ETL_ROLE"

        if env.lower() == 'dev':
            env_var['snf_database'] = 'DEV_TZ'
        if env.lower() == 'qa':
            env_var['snf_database'] = 'QA_TZ'
        if env.lower() == 'prod':
            env_var['snf_database'] = 'PROD_TZ'

        return env_var
    except Exception as e:
        logging.error(f"Error in connecting to Snowflake: {e}")


# Function to connect to SFTP
def connect_to_sftp(hostname, username, password):
    try:
        transport = paramiko.Transport((hostname, 22))
        transport.connect(username=username, password=password)
        return paramiko.SFTPClient.from_transport(transport)
    except Exception as e:
        logging.error(f"Error in connecting to SFTP: {e}")
        return None


# Get smtplib object using airflow config details
def get_smtp_obj():
    try:
        smtp_host = conf.get('smtp', 'SMTP_HOST')
        smtp_port = conf.getint('smtp', 'SMTP_PORT')
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
        smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
        smtp_obj.starttls()
        smtp_obj.login(smtp_from, smtp_pwd)
        return smtp_obj
    except Exception as e:
        logging.error(f"Error in getting SMTP object: {e}")
        return None


# this function will download files from the specified SFTP to a location in the specified S3 bucket
def download_files(source_foldername, target_foldername):
    try:
        s3_client = get_boto_client('s3')
        s3_bucket = Variable.get('edw_s3_bucket')
        sftp_username = get_ssm_value('/edw/users/smartrentsftp/username')
        sftp_password = get_ssm_value('/edw/users/smartrentsftp/password')
        host = 's-cf3c7873dbea4a60b.server.transfer.us-east-1.amazonaws.com'
        todays_date = datetime.now().strftime("%Y%m%d")
        # Connect to a Transport server
        with connect_to_sftp(host, sftp_username, sftp_password) as sftp:
            # change to a subdirectory if required
            sftp.chdir(source_foldername)
            for entry in sftp.listdir_attr(""):
                mode = entry.st_mode
                # we have a regular file, not a folder
                if S_ISREG(mode):
                    f = entry.filename
                    if Path(f).suffix == '.csv' and f'hub_status-{todays_date}-' in f:
                        with BytesIO() as data:
                            logging.info(f'Downloading file {f} from SFTP to S3')
                            sftp.getfo(f, data)
                            data.seek(0)
                            s3_client.upload_fileobj(data, s3_bucket, target_foldername + f)
                            logging.info(f'File {f} downloaded successfully')
    except Exception as e:
        logging.error(f"Error in downloading files: {e}")

# sftp to smartrent


def copy_files(source_path, destination_path):
    try:
        s3_bucket = Variable.get('edw_s3_bucket')
        s3_resource = boto3.resource('s3')
        s3_client = get_boto_client('s3')
        current_date_str = datetime.now().strftime('%Y%m%d')
        source_keys = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=source_path, Delimiter="/")

        for key in source_keys['Contents']:
            if f'hub_status-{current_date_str}' in key['Key']:
                target_key = str(key['Key']).replace(source_path, destination_path)
                logging.info(f"Target path is: {target_key}")
                copy_source = {'Bucket': s3_bucket, 'Key': key['Key']}
                logging.info(f"Source path & file to copy is: {copy_source}")
                s3_resource.meta.client.copy_object(
                    Bucket=s3_bucket,
                    CopySource=copy_source,
                    Key=target_key
                )
                logging.info(f"File {key['Key']} copied successfully.")
                break  # Exit the loop after copying the desired file

    except Exception as e:
        logging.error(f"Error in copying files: {e}")

# smart rent to processed


def archive_files(source_path, destination_path):
    try:
        s3_bucket = Variable.get('edw_s3_bucket')
        s3_resource = boto3.resource('s3')
        s3_client = get_boto_client('s3')
        current_date_str = datetime.now().strftime('%Y%m%d')
        source_keys = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=source_path, Delimiter="/")
        for key in source_keys['Contents']:
            if f'hub_status-{current_date_str}' in key['Key']:
                filetimestamp = datetime.now().strftime("%Y%m%d%H%M%S")
                targetfilename = str(key['Key']).split('/')[-1].split('.')[0] + '_IsProcessedOn_' + filetimestamp + '.csv'
                targetkey = destination_path + targetfilename
                sourcekey = str(key['Key'])
                logging.info(f"Sourcekey for the file is : {sourcekey}")
                logging.info(f"Filetimestamp for the file is : {filetimestamp}")
                logging.info(f"File which is archiving : {targetfilename}")
                logging.info(f"S3 path with file location,where archiving is completed : {targetkey}")
                copy_source = {'Bucket': s3_bucket, 'Key': sourcekey}
                s3_resource.meta.client.copy_object(
                    Bucket=s3_bucket,
                    CopySource=copy_source,
                    Key=targetkey
                )
                s3_resource.meta.client.delete_object(
                    Bucket=s3_bucket,
                    Key=sourcekey
                )
                logging.info(f"Path which is deleted, Bucket is: {s3_bucket} and S3 folder is: {sourcekey} ")
    except Exception as e:
        logging.error(f"Error in archiving files: {e}")


def check_file_exists(s3_folder_path):
    try:
        s3_bucket = Variable.get('edw_s3_bucket')
        s3_client = get_boto_client('s3')
        current_date_str = datetime.now().strftime('%Y%m%d')
        response = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=s3_folder_path, Delimiter='/')
        for content in response.get('Contents', []):
            key = content['Key']
            if key.startswith(f'{s3_folder_path}hub_status-{current_date_str}-') and key.endswith('.csv'):
                if key.split('/')[-1] != "":
                    return 1
        return 0
    except Exception as e:
        logging.error(f"Error in checking file existence: {e}")
        return 0  # Return 0 to indicate failure in case of an exception


def process_files(s3_folder_path):
    try:
        s3_client = get_boto_client('s3')
        client = aws_utility.create_client('ssm')
        sf_secret = get_snowflake_info(client)
        params = {'snowflake_user': sf_secret['snf_user'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['snf_warehouse'],
                  'database': sf_secret['snf_database'],
                  'schema': sf_secret['snf_schema'],
                  'snowflake_role': sf_secret['snf_role']
                  }
        snf_database = sf_secret['snf_database']
        snf_schema = sf_secret['snf_schema']
        cur = SnowflakeCursor(params)
        env = Variable.get("env")
        s3_bucket = Variable.get('edw_s3_bucket')
        response = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=s3_folder_path, Delimiter='/')

        current_date_str = datetime.now().strftime('%Y%m%d')

        latest_file = None
        latest_time = None

        for content in response.get('Contents', []):
            file_key = content.get('Key')
            if file_key and file_key.split('/')[-1].startswith(f'hub_status-{current_date_str}'):
                if latest_time is None or content['LastModified'] > latest_time:
                    latest_file = content
                    latest_time = content['LastModified']

        if latest_file:
            file_name = str(latest_file.get('Key').split('/')[-1]).split('.')[0]
            logging.info(f"file which is going to process is: {file_name}")
            s = snowflake_audit()
            s.start_audit(cur, 'STAGINGSMARTRENTUNIT', snf_schema, dag.dag_id, 'insert_data')
            cur.execute(f"CALL {snf_database}.{snf_schema}.SP_SMARTRENTSMARTHOMES_LOAD('{file_name}')")
            logging.info(f"SP_SMARTRENTSMARTHOMES_LOAD is executed in {env} environment")
        else:
            logging.info("No files found in the S3 folder for the current date.")
    except Exception as e:
        logging.error(f"Error in processing files: {e}")


def pause_and_fail_dag():
    try:
        dag_session = airflow.settings.Session()
        dag_query = dag_session.query(DagModel).filter(DagModel.dag_id == dag.dag_id)
        dag_obj = dag_query.first()
        dag_obj.is_paused = True
        dag_session.commit()
        dag_session.close()
        raise ValueError('File not Found')
    except Exception as e:
        logging.error(f"Error in pausing and failing DAG: {e}")


def orchestrator():
    try:
        edw_smartrent = Variable.get('edw_smartrent')
        files_from_SFTP = edw_smartrent + 'FilesFromSFTP/'
        rootdir = '/aws-transfer-s-cf3c7873dbea4a60b-shared-services-invh/smartrent'
        smartrent_filepath = edw_smartrent + 'SmartRent/'
        logging.info(f"Smartrent filepath is: {smartrent_filepath}")
        processedfiles_filepath = edw_smartrent + 'ProcessedFiles/'
        logging.info(f"Processed folder filepath is: {processedfiles_filepath}")
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        logging.info(f"Given SMTP is: {smtp_from}")
        todays_date = datetime.now().strftime("%Y%m%d")
        download_files(rootdir, files_from_SFTP)
        logging.info('downloading files from the specified SFTP to a location in the specified S3bucket')
        copy_files(files_from_SFTP, smartrent_filepath)
        logging.info('Copying files from SFTP to Smartrent is achieved')
        file_exists = check_file_exists(files_from_SFTP)
        logging.info(f"File exists count is: {file_exists}")
        logging.info(file_exists)
        if file_exists == 1:
            process_files(files_from_SFTP)
            archive_files(smartrent_filepath, processedfiles_filepath)
            logging.info('The Processed file is archived')
        else:
            obj = get_smtp_obj()
            alert_to = Variable.get("EDW_ALERT_EMAIL")
            ALERT_TO = alert_to
            env = Variable.get("env")
            environment = env.upper()
            msg = MIMEMultipart('alternative')
            filename = f'hub_status-{todays_date}-*.csv'
            smtp_body = f"""
            <html>
            <head></head>
            <body>
            <p>SmartRent file has not been processed. File {filename} is</p>
            <p>not available in external source folder. Please download and process today's</p>
            <p>file manually and move it to archive location.</p>
            </body>
            </html>
            """
            msg['Subject'] = f"StagingSmartRentlSmartHomesETL Failed {environment}"
            msg['From'] = smtp_from
            mime_body = MIMEText(smtp_body, 'html')
            msg.attach(mime_body)
            obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
            obj.quit()
            pause_and_fail_dag()
    except Exception as e:
        logging.error(f"Error in orchestrator: {e}")


start_download = DummyOperator(
    task_id='start_download',
    dag=dag
)

orchestrator = PythonOperator(
    task_id='orchestrator',
    python_callable=orchestrator,
    provide_context=True,
    dag=dag
)

end_download = DummyOperator(
    task_id='end_download',
    dag=dag
)

start_download >> orchestrator >> end_download
