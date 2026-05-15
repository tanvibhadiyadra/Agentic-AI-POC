import boto3
import smtplib
import pendulum
import logging
import requests
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from custom.common.email_alert import email_alert
from airflow.configuration import conf
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
# from custom.common.snowflake_audit import snowflake_audit


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    'edw-adhoc-property-information-report',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval=None,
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


def property_information_report(**kwargs):
    env = Variable.get("env")
    try:
        # Glue Job Operator
        run_glue_job = GlueJobOperator(
            task_id='property_information_report',
            job_name=f'edw-property-information-report-{env}-invh',
            script_args={'--DAG_ID': kwargs['dag'].dag_id,
                         '--TASK_ID': 'property_information_report',
                         '--CHUNK_SIZE': Variable.get('edw_property_information_report_chunksno')},
            region_name='us-east-1'
        )

        run_glue_job.execute(context=kwargs)
    except Exception as e:
        # Log the error with details
        logging.error(f"An error occurred during the Glue job execution: {str(e)}")
        raise e

    logging.info('Property Information Report Generated')


def conditional_upload_file_from_sharepoint_to_s3():
    flag = Variable.get('sharepoint_ingestion_flag_propertyinformationreport')  # default_var='no'
    if flag.lower() == 'yes':
        upload_to_sharepoint()
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


def upload_to_sharepoint():
    env = Variable.get("env")
    # Initialize S3 client
    s3_client = _get_boto_client('s3')

    # Set S3 file path
    bucket = Variable.get('edw_s3_bucket')
    s3_file_key = Variable.get('edw_property_information_report_s3key')+'Property Information Report '+datetime.now().strftime('%m.%d.%Y') + '.xlsx'  # Update with your S3 file key

    # Set SharePoint details
    site_id = 'd6567a36-7081-4850-b012-5f662615041c'
    drive_id = 'b!NnpW1oFwUEiwEl9mJhUEHLTVMsxpY3hLh6veK_VB0sEVwx8b88YlQKFaObBDQEbo'
    file_name = s3_file_key.split(Variable.get('edw_property_information_report_s3key'))[-1]  # Specify the file name as it should appear in SharePoint

    # Download file from S3
    try:
        response = s3_client.get_object(Bucket=bucket, Key=s3_file_key)
        file_content = response['Body'].read()

        # Authenticate and get an access token
        client_id = _get_ssm_value('/edw/users/sharepoint/client_id')
        client_secret = _get_ssm_value('/edw/users/sharepoint/client_secret')
        tenant_id = _get_ssm_value('/edw/users/sharepoint/tenant_id')

        if (env == 'prod'):
            library_name = 'Live'
        elif (env == 'qa'):
            library_name = 'QA'
        else:
            library_name = 'Dev'

        auth_url = f'https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token'
        data = {
            'grant_type': 'client_credentials',
            'client_id': client_id,
            'client_secret': client_secret,
            'scope': 'https://graph.microsoft.com/.default'
        }
        response = requests.post(auth_url, data=data)
        access_token = response.json()['access_token']

        # Upload file to SharePoint
        upload_url = f'https://graph.microsoft.com/v1.0/sites/{site_id}/drives/{drive_id}/root:/{library_name}/{file_name}:/content'
        headers = {
            'Authorization': f'Bearer {access_token}',
            'Content-Type': 'text/plain'  # Adjust content type as needed
        }

        response = requests.put(upload_url, headers=headers, data=file_content)
        print(response.status_code)
        logging.info(response.status_code)
        if response.status_code in [200, 201]:
            logging.info(f"File {file_name} uploaded successfully to SharePoint.")
        else:
            logging.error(f"Error uploading file {file_name} to SharePoint: {response.text}")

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
        <p>'Property Information Report' file has been successfully uploaded to SharePoint today.</p>
        <br>
        </body>
        </html>
        """
        msg['Subject'] = f"Property Information Report file pushed to S3 {environment}"
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)
        # send mail and close smtplib object connection
        obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
        obj.quit()

    except Exception as e:
        logging.error(f"Error: {str(e)}")


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)


property_information_report = PythonOperator(
    task_id='property_information_report',
    python_callable=property_information_report,
    provide_context=True,
    dag=dag,
    on_failure_callback=email_alert
)


conditional_upload_file_from_sharepoint_to_s3 = PythonOperator(
    task_id='conditional_upload_file_from_sharepoint_to_s3',
    python_callable=conditional_upload_file_from_sharepoint_to_s3,
    provide_context=True,
    dag=dag
)


end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)


# execution flow
start_extract >> property_information_report >> conditional_upload_file_from_sharepoint_to_s3 >> end_extraction
