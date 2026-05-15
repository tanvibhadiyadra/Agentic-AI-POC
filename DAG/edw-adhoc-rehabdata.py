import logging
import pendulum
import requests
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert, email_on_success
from datetime import datetime
from pytz import timezone
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.configuration import conf
from custom.common.snowflake_audit import snowflake_audit
from airflow.models import Variable
from io import BytesIO
from custom.common.aws_utility import aws_utility
import boto3

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 1, 4, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    'edw-adhoc-rehabdata',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='00 06 * * *',
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


def _get_ssm_value(name):
    ssm_client = aws_utility.create_client('ssm')
    response = ssm_client.get_parameter(Name=name, WithDecryption=True)
    return response['Parameter']['Value']


# Get smtplib object using airflow config details
def _get_smtp_obj():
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


def staging_rehab():
    logging.info('calling rerun check and file archive, upload if file exists')
    rerun_flag = archivefile()

    if (rerun_flag == 'N'):
        # client = boto3.client('ssm', region_name='us-east-1')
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
        cursor = SnowflakeCursor(params)
        s.start_audit(cursor, 'REHAB_COPY_COMMAND',
                      'EDW_STAGING', dag.dag_id, 'copy_data')
        cursor.execute("call {database}.{schema}.REHAB_COPY_COMMAND()".format(
            database=database, schema=schema))
        cursor.close()

        orig_file = Variable.get('edw-rehabdata-s3key') + 'RehabData' + '.csv'
        conditional_upload_file_from_sharepoint_to_s3(orig_file)
        send_success_email()
        BytesIO()


def send_success_email():
    try:
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        alert_to = Variable.get("EDW_BI_ALERT_EMAIL")
        ALERT_TO = alert_to
        env = Variable.get("env")
        env_ = env.upper()
        msg = MIMEMultipart('alternative')
        filename = 'RehabData.csv'
        smtp_body = f"""
        <html>
        <head></head>
        <body>
        <p>RehabData file process has been successfully completed and the
        file {filename} has been uploaded to the target folder.</p>
        </body>
        </html>
        """
        msg['Subject'] = f"""
        RehabData process completed successfully in {env_} environment"""
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)
        obj.sendmail(to_addrs=ALERT_TO,
                     from_addr=smtp_from, msg=msg.as_string())
        obj.quit()
    except Exception as e:
        logging.error(f"Error in send_success_email: {e}")


def connecttos3(bucket_name):
    s3 = boto3.resource('s3')
    bucket = s3.Bucket(bucket_name)
    return bucket


def archivefile():
    try:
        s3_resource = boto3.resource('s3')
        s3_client = aws_utility.create_client('s3')
        s3_bucket = Variable.get('edw_s3_bucket')
        source_path = Variable.get('edw-rehabdata-s3key')
        destination_path = source_path + 'Archive/'
        source_keys = s3_client.list_objects_v2(Bucket=s3_bucket,
                                                Prefix=source_path+"RehabData",
                                                Delimiter="/")
        if source_keys["KeyCount"] != 0:
            for key in source_keys['Contents']:
                pattern = 'RehabData'
                rehabfilelastmodified = key['LastModified'].strftime(
                    "%Y-%m-%d")
                logging.info(f"lastmodified is {rehabfilelastmodified}")
                todaydate = datetime.now().strftime("%Y-%m-%d")
                logging.info(f"todaydate is {todaydate}")
                if (todaydate == rehabfilelastmodified):
                    print("RehabData.csv file already generated for today")
                    rerun_check = 'Y'
                    return rerun_check
                else:
                    print("RehabData.csv file is not generated for today")
                    rerun_check = 'N'

                    filename = key['Key'].split('/')[2]
                    logging.info(f"filename is {filename}")
                    if pattern in filename:
                        filetimestamp = datetime.now(timezone(
                            'America/Chicago')).strftime("%Y-%m-%d %H.%M.%S")
                        targetfilename = 'RehabData(' + filetimestamp + ').csv'
                        targetkey = destination_path + targetfilename
                        sourcekey = str(key['Key'])
                        logging.info(f"""Sourcekey for the file is :
                                     {sourcekey}""")
                        logging.info(f"File to be archived : {targetfilename}")
                        logging.info(f"""S3 path with file location,where
                                     archiving is completed : {targetkey}""")
                        copy_source = {'Bucket': s3_bucket, 'Key': sourcekey}
                        s3_resource.meta.client.copy_object(
                            Bucket=s3_bucket,
                            CopySource=copy_source,
                            Key=targetkey
                        )

                        conditional_upload_file_from_sharepoint_to_s3(targetkey)

                        s3_resource.meta.client.delete_object(
                            Bucket=s3_bucket,
                            Key=sourcekey
                        )
                        logging.info(f"""Path which is deleted, Bucket is:
                                     {s3_bucket} and S3 folder is:
                                     {sourcekey}""")
                    return rerun_check
        else:
            print("There is no RehabData.csv file in the main S3 folder")
            rerun_check = 'N'
            return rerun_check
    except Exception as e:
        logging.error(f"Error in archiving files: {e}")


def get_access_token():

    # Authenticate and get an access token
    client_id = _get_ssm_value('/edw/users/sharepoint/client_id')
    client_secret = _get_ssm_value('/edw/users/sharepoint/client_secret')
    tenant_id = _get_ssm_value('/edw/users/sharepoint/tenant_id')

    auth_url = f"""https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"""
    data = {
        'grant_type': 'client_credentials',
        'client_id': client_id,
        'client_secret': client_secret,
        'scope': 'https://graph.microsoft.com/.default'
    }
    response = requests.post(auth_url, data=data)
    access_token = response.json()['access_token']
    logging.info('retrieved access token')
    print('retrieved access token')

    return access_token


def create_upload_session(access_token, file_name):

    # Set SharePoint details
    site_id = 'bb20f148-f18c-4aa5-9964-a67239a375ac'
    d_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJksn9Mx5oRnQqrPHFCSTgnW'
    env = Variable.get("env")
    if (env == 'prod'):
        library_name = 'Live'
    elif (env == 'qa'):
        library_name = 'QA'
    else:
        library_name = 'Dev'

    # Upload file to SharePoint
    upload_url = f"""https://graph.microsoft.com/v1.0/sites/{site_id}/drives/{d_id}/root:/{library_name}/{file_name}:/createUploadSession"""

    headers = {
        'Authorization': f'Bearer {access_token}',
        'Content-Type': 'application/json'  # Adjust content type as needed
    }
    body = {"item": {"@microsoft.graph.conflictBehavior": "replace"}}
    response = requests.post(upload_url, headers=headers, json=body)
    response.raise_for_status()
    logging.info('retrieved upload url')
    print('retrieved upload url')

    return response.json().get('uploadUrl')


# Function to decide whether to upload file from SharePoint to S3 based on the 'flag' variable
def conditional_upload_file_from_sharepoint_to_s3(file):
    flag = Variable.get('sharepoint_ingestion_flag_rehabdata')  # default_var='no'
    if flag.lower() == 'yes':
        upload_to_sharepoint(file)
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


def upload_to_sharepoint(upload_file):

    # Initialize S3 client
    s3_client = aws_utility.create_client('s3')
    bucket = Variable.get('edw_s3_bucket')
    s3_file_key = upload_file  # Update with your S3 file key
    file_name = s3_file_key.split(Variable.get('edw-rehabdata-s3key'))[-1]
    s3_object = s3_client.get_object(Bucket=bucket, Key=s3_file_key)
    file_size = s3_object['ContentLength']
    logging.info(f'file size {file_size}')
    print(f'file size {file_size}')
    file_body = s3_object['Body']
    chunk_size = 3276800

    # Download file from S3
    try:
        access_token = get_access_token()
        upload_url = create_upload_session(access_token, file_name)
        logging.info(f'created new upload session: {upload_url}')
        print(f'created new upload session: {upload_url}')

    except Exception as e:
        logging.error(f"Error: {str(e)}")

    try:
        start_byte = 0
        while start_byte < file_size:
            end_byte = min(start_byte + chunk_size - 1, file_size-1)
            logging.info(f'end_byte {end_byte}')
            print(f'end_byte {end_byte}')
            chunk = file_body.read(chunk_size)
            content_range = f'bytes {start_byte}-{end_byte}/{file_size}'
            headers = {'Content-Length': str(len(chunk)),
                       'Content-Range': content_range
                       }

            response = requests.put(upload_url, headers=headers, data=chunk)
            response.raise_for_status()
            start_byte = end_byte + 1

        print(str(response.status_code))
        print(str(response.json()))
        logging.info(f'response status_code {response.status_code}')
        logging.info(f'response json {response.json()}')
        if response.status_code in [200, 201]:
            logging.info(f"""File {file_name} uploaded
                         successfully to SharePoint""")
        else:
            logging.error(f"""Error uploading file {file_name}
                          to SharePoint: {response.text}""")

    except Exception as e:
        logging.error(f"Error: {str(e)}")


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

staging_rehab = PythonOperator(
    task_id='staging_rehab',
    python_callable=staging_rehab,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow
start_extract >> staging_rehab >> end_extraction
