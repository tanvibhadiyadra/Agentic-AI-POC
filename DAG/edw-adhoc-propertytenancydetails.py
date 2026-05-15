from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_audit import snowflake_audit
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from custom.common.email_alert import email_alert, email_on_success
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.configuration import conf
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.models import Variable
import logging
import pendulum
import requests
from custom.common.aws_utility import aws_utility


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-adhoc-propertytenancydetails',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='00 07 * * *',
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    ssm_client = aws_utility.create_client('ssm')
    response = ssm_client.get_parameter(Name=name, WithDecryption=True)
    return response['Parameter']['Value']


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


def property_tenancy_details():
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
    s = snowflake_audit()

    try:
        cursor = SnowflakeCursor(params)
        s.start_audit(cursor, 'PROPERTYTENANCYDETAILS', 'EDW_STAGING',
                      dag.dag_id, 'property_tenancy_details')
        sp_call = "Call " + env + "_TZ.EDW_STAGING" + \
            ".SP_PROPERTYTENANCYDETAILS();"
        cursor.execute(sp_call)
        cursor.close()

    except Exception as e:
        logging.info(e)
        raise e


# Function to decide whether to upload file from SharePoint to S3 based on the 'flag' variable
def conditional_upload_file_from_sharepoint_to_s3():
    flag = Variable.get('sharepoint_ingestion_flag_propertytenancydetails')  # default_var='no'
    if flag.lower() == 'yes':
        upload_to_s3_and_sharepoint()
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


def upload_to_s3_and_sharepoint():
    env = Variable.get("env")

    try:
        bucket = Variable.get("edw_s3_bucket")

        key = 'edw-adhoc-loads/property_tenancy_details/property_tenancy_details.csv'

        # Create a new key for the renamed file
        newfilename = 'edw-adhoc-loads/property_tenancy_details/PropertyAndTenancyDetails (' + \
            datetime.now().strftime('%Y-%m-%d %H.%M.%S')+').csv'

        s3_client = aws_utility.create_client('s3')

        # Copying the original file to a newfile name
        copy_source = {'Bucket': bucket, 'Key': key}
        s3_client.copy_object(CopySource=copy_source, Bucket=bucket,
                              Key=newfilename)
        logging.info('Copied the original file to a new file and name')

        # Deleting the orignal file
        s3_client.delete_object(Bucket=bucket, Key=key)
        logging.info('Deleted the original file')

        # Code to Upload to sharepoint starts
        # Set SharePoint details
        site_id = 'd6567a36-7081-4850-b012-5f662615041c'
        drive_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJnXMXnpfqTLSqGyHSw1CsHs'
        file_name = newfilename.split('edw-adhoc-loads/property_tenancy_details/')[-1]  # Specify the file name as it should appear in SharePoint
        logging.info(file_name)
        env = Variable.get("env")

        # Download file from S3
        try:
            response = s3_client.get_object(Bucket=bucket, Key=newfilename)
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

        except Exception as e:
            logging.error(f"Error: {str(e)}")
        # Code to Upload to sharepoint ends

        # Send Success email
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        alert_to = Variable.get("EDW_ALERT_EMAIL")
        environment = env.upper()
        msg = MIMEMultipart('alternative')
        smtp_body = """\
        <html>
        <head></head>
        <body>
        <p>Property Tenancy Details file has been successfully pushed to S3 & Sharepoint.</p>
        <br>
        </body>
        </html>
        """
        msg['Subject'] = f"Property Tenancy Details file pushed to S3 & Sharepoint{environment}"
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)
        # send mail and close smtplib object connection
        obj.sendmail(to_addrs=alert_to,
                     from_addr=smtp_from, msg=msg.as_string())
        obj.quit()

    except Exception as e:
        logging.info(e)
        raise e


start_extract = DummyOperator(task_id='start_extract', dag=dag)

property_tenancy_details = PythonOperator(
    task_id='property_tenancy_details',
    python_callable=property_tenancy_details,
    dag=dag
)

conditional_upload_file_from_sharepoint_to_s3 = PythonOperator(
    task_id='conditional_upload_file_from_sharepoint_to_s3',
    python_callable=conditional_upload_file_from_sharepoint_to_s3,
    dag=dag
)

end_extraction = DummyOperator(task_id='end_extraction', dag=dag)

start_extract >> property_tenancy_details >> conditional_upload_file_from_sharepoint_to_s3 >> end_extraction
