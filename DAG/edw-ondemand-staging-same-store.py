import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from custom.common.email_alert import email_alert
from airflow.configuration import conf
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from datetime import date
from custom.common.email_alert import email_on_success
from airflow.models import Variable
from custom.common.snowflake_audit import snowflake_audit
import logging
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
import requests
import pendulum

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-ondemand-staging-same-store',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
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


def upload_file_from_sharepoint_to_s3():
    client_id = _get_ssm_value('/edw/users/sharepoint/client_id')
    client_secret = _get_ssm_value('/edw/users/sharepoint/client_secret')
    tenant_id = _get_ssm_value('/edw/users/sharepoint/tenant_id')
    drive_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJnSge-fBBlWR74fdDfZW2hM'
    s3_bucket_name = Variable.get('edw_s3_bucket')
    s3_key = "EDWRawData/StagingSameStore/"

    try:
        auth_url = f'https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token'
        data = {
            'grant_type': 'client_credentials',
            'client_id': client_id,
            'client_secret': client_secret,
            'scope': 'https://graph.microsoft.com/.default'
        }
        logging.info(data)
        response = requests.post(auth_url, data=data)
        access_token = response.json()['access_token']
        logging.info(access_token)
        file_url = f'https://graph.microsoft.com/v1.0/drives/{drive_id}/items/root:/UnifiedSameStore.txt:/content'

        headers = {
            'Authorization': f'Bearer {access_token}',
            'Content-Type': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        }
        logging.info(headers)
        response = requests.get(file_url, headers=headers)
        logging.info(response.status_code)
        logging.info(response)
        file_content = response.content
        logging.info(file_content)

        s3 = _get_boto_client('s3')
        s3.put_object(Bucket=s3_bucket_name, Key=s3_key + 'UnifiedSameStore.txt', Body=file_content)
        logging.info(s3)

        logging.info("text file uploaded to S3 successfully")

    except Exception as e:
        logging.error(f"Error occurred while uploading file to S3: {str(e)}")


def staging_same_store():
    s3_client = _get_boto_client('s3')
    env = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    if env.upper() in ["DEV", "QA"]:
        snf_warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        snf_warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'
    snf_role = f"SVC_{env.upper()}_ETL_ROLE"
    snf_database = f"{env.upper()}_TZ"
    snf_schema = 'EDW_STAGING'

    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': snf_warehouse,
              'database': snf_database,
              'schema': snf_schema,
              'snowflake_role': snf_role
              }
    cur = SnowflakeCursor(params)

    S3_BUCKET = Variable.get("edw_s3_bucket")
    logging.info(S3_BUCKET)
    edw_samestore = Variable.get('edw_samestore')
    logging.info(edw_samestore)

    # Retrieve the files in the bucket name
    response = s3_client.list_objects_v2(
        Bucket=S3_BUCKET,
        Prefix=edw_samestore + "UnifiedSameStore")
    files = response.get("Contents")
    logging.info(files)
    if files:
        for file in files:
            cur_filename = file['Key']
            logging.info(cur_filename)
            today = str(date.today())
            s = snowflake_audit()
            s.start_audit(cur, 'SAMESTORELIST', snf_schema, dag.dag_id, 'insert_data')
            # Calling the Stored Proc which will Insert, Delete
            # & Update the final table
            cur.execute(
                "CALL {database}.{schema}.SP_STAGINGSAMESTORE()".format(database=snf_database, schema=snf_schema))
            logging.info('SP_STAGINGSAMESTORE is executed')
            res = cur.fetchall()
            s.end_success_audit(res)
            # Create a Soucre Dictionary that Specifies Bucket Name
            # and Key Name of the Object to Be Copied

            copy_source = {'Bucket': S3_BUCKET, 'Key': cur_filename}
            cp_key = edw_samestore + 'archive/'
            logging.info("cp_key: " + cp_key)  # Check if cp_key is correctly formatted
            copied_filename = cp_key + 'UnifiedSameStore_processed' + today + '.csv'
            logging.info("Copied filename: " + copied_filename)  # Log the final copied filename
            s3_client.copy_object(
                CopySource=copy_source, Bucket=S3_BUCKET, Key=copied_filename)
            logging.info('File is processed, renamed & archived')

            # To Delete the File After Copying It to the Archive Directory
            s3_client.delete_object(Bucket=S3_BUCKET, Key=cur_filename)
            logging.info('Original File is deleted')

            obj = _get_smtp_obj()
            smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
            ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
            environment = env.upper()
            msg = MIMEMultipart('alternative')
            smtp_body = """\
            <html>
            <head></head>
            <body>
            <p>SameStore file has been processed for today: {0}.</p>
            <br>
            </body>
            </html>
            """.format(datetime.today().strftime('%Y-%m-%d'))
            msg['Subject'] = f"SameStore file \
            has been processed for today in {environment}"
            msg['From'] = smtp_from
            mime_body = MIMEText(smtp_body, 'html')
            msg.attach(mime_body)
            # send mail and close smtplib object connection
            obj.sendmail(to_addrs=ALERT_TO,
                         from_addr=smtp_from, msg=msg.as_string())
            obj.quit()

    else:
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
        environment = env.upper()
        msg = MIMEMultipart('alternative')
        smtp_body = """\
        <html>
        <head></head>
        <body>
        <p>SameStore file has not been received for today - {0}.</p>
        <br>
        </body>
        </html>
        """.format(datetime.today().strftime('%Y-%m-%d'))
        msg['Subject'] = f"SameStore file \
        has not been received for today in {environment}"
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)
        # send mail and close smtplib object connection
        obj.sendmail(to_addrs=ALERT_TO,
                     from_addr=smtp_from, msg=msg.as_string())
        obj.quit()


# Function to decide whether to upload file from SharePoint to S3 based on the 'flag' variable
def conditional_upload_file_from_sharepoint_to_s3():
    flag = Variable.get('sharepoint_ingestion_flag_stagingsamestore')  # default_var='no'
    if flag.lower() == 'yes':
        upload_file_from_sharepoint_to_s3()
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

conditional_upload_files_task = PythonOperator(
    task_id='conditional_upload_file_from_sharepoint_to_s3',
    python_callable=conditional_upload_file_from_sharepoint_to_s3,
    provide_context=True,
    dag=dag
)

staging_same_store = PythonOperator(
    task_id='staging_same_store',
    python_callable=staging_same_store,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow
start_extract >> conditional_upload_files_task >> staging_same_store >> end_extraction
