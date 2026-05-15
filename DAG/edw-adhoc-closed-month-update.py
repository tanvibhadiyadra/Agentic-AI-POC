import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable
import smtplib
from datetime import datetime
import pandas as pd
from io import BytesIO
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import pendulum
from custom.common.snowflake_utility import SnowflakeCursor, get_snowflake_engine
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from airflow.configuration import conf
from custom.common.aws_utility import aws_utility
import requests

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 4, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-adhoc-closed-month-update',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='0 3 * * *',
    on_failure_callback=email_alert
)


# Function to get boto3 client for the specified service
def _get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


# Function to get decrypt value of the specified parameter store
def _get_ssm_value(name):
    client = _get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
    return value


# Function to get smtplib object using airflow config details
def _get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


# This dag uses Variable.get('edw_s3_bucket'), Variable.get('edw_closedmonthupdate'), Variable.get('EDW_ALERT_EMAIL')
# Task function to update closed month data
def upload_file_from_sharepoint_to_s3():
    client_id = _get_ssm_value('/edw/users/sharepoint/client_id')
    client_secret = _get_ssm_value('/edw/users/sharepoint/client_secret')
    tenant_id = _get_ssm_value('/edw/users/sharepoint/tenant_id')
    drive_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJkcV1HY7eT4TZVyvL2dCXRY'
    s3_bucket_name = Variable.get('edw_s3_bucket')
    s3_key = "EDWRawData/ClosedMonthUpdate/"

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
        file_url = f'https://graph.microsoft.com/v1.0/drives/{drive_id}/items/root:/LatestClosedMonth.txt:/content'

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
        s3.put_object(Bucket=s3_bucket_name, Key=s3_key + 'LatestClosedMonth.txt', Body=file_content)
        logging.info(s3)

        logging.info("text file uploaded to S3 successfully")

    except Exception as e:
        logging.error(f"Error occurred while uploading file to S3: {str(e)}")


def get_snowflake_info():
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


def closed_month_update(**kwargs):
    cur_dt_tm = str(datetime.now())
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    s3_client = _get_boto_client('s3')
    env = Variable.get("env")
    S3_BUCKET = Variable.get('edw_s3_bucket')
    edw_closedmonthupdate = Variable.get('edw_closedmonthupdate')
    prefix = edw_closedmonthupdate + 'LatestClosedMonth'
    logging.info(prefix)
    ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
    logging.info(ALERT_TO)
    sf_secret = get_snowflake_info()
    snf_params = {
        'snowflake_user': sf_secret['snf_user'],
        'account': sf_secret['snf_account'],
        'warehouse': sf_secret['snf_warehouse'],
        'database': sf_secret['snf_database'],
        'schema': sf_secret['snf_schema'],
        'snowflake_role': sf_secret['snf_role']
    }
    snf_database = sf_secret['snf_database']
    snf_schema = sf_secret['snf_schema']

    cur = SnowflakeCursor(snf_params)

    response = s3_client.list_objects_v2(
        Bucket=S3_BUCKET,
        Prefix=prefix)
    files = response.get("Contents")
    logging.info(files)

    if files:
        for file in files:
            cur.execute("TRUNCATE TABLE {database}.{schema}.TEMP_CLOSEDMONTHUPDATE"
                        .format(database=snf_database, schema=snf_schema))
            cur_filename = file['Key']
            logging.info(cur_filename)
            try:
                # Read the CSV file in the Bucket
                obj = s3_client.get_object(Bucket=S3_BUCKET, Key=file['Key'])
                logging.info("Object retrieved successfully: {}".format(obj))

                # Check if the object has data
                if obj['ContentLength'] == 0:
                    logging.warning("Empty file: {}".format(cur_filename))
                else:
                    cmu_data = pd.read_csv(BytesIO(obj['Body'].read()), sep="|")

            except pd.errors.EmptyDataError:
                logging.warning("Empty file: {}".format(cur_filename))

            except Exception as e:
                logging.error("Error reading file {}: {}".format(cur_filename, e))

            cmu_data.rename(columns={'SystemSettingCode': 'SYSTEMSETTINGCODE',
                                     'SystemSettingValue': 'SYSTEMSETTINGVALUE'}, inplace=True)
            cmu_data["W_UPDATEUSER"] = 'SYSADMIN'

            # Load file to a Temp table in Snowflake
            sf_conn = get_snowflake_engine(snf_params)
            db_schema = f"{snf_database}.EDW_STAGING"
            db_edw = f"{snf_database}"
            logging.info(db_schema)
            cmu_data.to_sql(name='TEMP_CLOSEDMONTHUPDATE', schema=db_schema,
                            con=sf_conn, index=False, if_exists='append',
                            chunksize=10000, method='multi')

            cur.execute("SELECT TOP 1 " +
                        "CASE WHEN SUM(CODEPRESENT) = 0 THEN 0 " +
                        "ELSE 1 END FROM (SELECT " +
                        "CASE WHEN CLOSEDMONTHCODE IN(SELECT " +
                        f"SYSTEMSETTINGCODE FROM {db_schema}.TEMP_CLOSEDMONTHUPDATE) THEN 1 ELSE 0 END AS CODEPRESENT " +
                        "FROM {database}.EDW.CLOSEDMONTH)".format(database=snf_database))
            op1 = cur.fetchone()[0]
            if op1 == 0:
                obj = _get_smtp_obj()
                smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                logging.info(smtp_from)
                environment = env.upper()
                msg = MIMEMultipart('alternative')
                smtp_body = """\
                <html>
                <head></head>
                <body>
                <p>Validation failed for ClosedMonthCode values in ClosedMonthUpdate file for {0}.</p>
                <br>
                </body>
                </html>
                """.format(datetime.today().strftime('%Y-%m-%d'))
                msg['Subject'] = """ClosedMonthCode values in ClosedMonthUpdate file failed in {0}""".format(environment)
                msg['From'] = smtp_from
                mime_body = MIMEText(smtp_body, 'html')
                msg.attach(mime_body)
                obj.sendmail(to_addrs=ALERT_TO,
                             from_addr=smtp_from, msg=msg.as_string())
                obj.quit()

            s = snowflake_audit()
            logging.info('Insert rows in System Setting table')
            s.start_audit(cur, 'CLOSEDMONTH', snf_schema, dag.dag_id, 'update_data')
            cur.execute(f"INSERT INTO {db_edw}.EDW.CLOSEDMONTH (" +
                        " SELECT 'UpdatedGeneralLedgerLastClosedMonth' as CLOSEDMONTHCODE, " +
                        " 'The Updated General Ledger Last Closed Month in YYYYMM format' as CLOSEDMONTHNAME, " +
                        " SYSTEMSETTINGVALUE AS CLOSEDMONTHVALUE, " +
                        " CONVERT_TIMEZONE('America/Los_Angeles', 'America/Chicago', CURRENT_TIMESTAMP()::timestamp_ntz) AS W_INSERTDATETIME, " +
                        " CONVERT_TIMEZONE('America/Los_Angeles', 'America/Chicago', CURRENT_TIMESTAMP()::timestamp_ntz) AS W_UPDATEDATETIME " +
                        f" FROM {db_schema}.TEMP_CLOSEDMONTHUPDATE )"
                        .format(database=snf_database))
            logging.info('Rows inserted in System Setting table')
            JOB_RUN = cur.fetchone()[0]
            logging.info(JOB_RUN)

            copy_source = {'Bucket': S3_BUCKET,
                           'Key': cur_filename}
            cp_key = edw_closedmonthupdate + "archive/"
            logging.info(cp_key)
            s3_client.copy_object(CopySource=copy_source,
                                  Bucket=S3_BUCKET, Key=cp_key + 'LatestClosedMonth_' + cur_dt_tm + '.txt')
            logging.info('File is processed, renamed & archived')

            # Delete the File After Copying to the Archive Dir
            s3_client.delete_object(Bucket=S3_BUCKET,
                                    Key=cur_filename)
            logging.info('Original File is deleted')

            # Send success email
            obj = _get_smtp_obj()
            smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
            environment = env.upper()
            msg = MIMEMultipart('alternative')
            smtp_body = """\
            <html>
            <head></head>
            <body>
            <p>Closed-Month-Update file has been successfully processed for this month.</p>
            <br>
            </body>
            </html>
            """
            msg['Subject'] = f"Closed-Month-Update file has been successfully processed for this month in {environment}"
            msg['From'] = smtp_from
            mime_body = MIMEText(smtp_body, 'html')
            msg.attach(mime_body)
            obj.sendmail(to_addrs=ALERT_TO,
                         from_addr=smtp_from, msg=msg.as_string())
            obj.quit()


# Function to decide whether to upload file from SharePoint to S3 based on the 'flag' variable
def conditional_upload_file_from_sharepoint_to_s3():
    flag = Variable.get('sharepoint_ingestion_flag_closedmonthupdate')  # default_var='no'
    if flag.lower() == 'yes':
        upload_file_from_sharepoint_to_s3()
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


# Define DAG tasks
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

closed_month_update_task = PythonOperator(
    task_id='closed_month_update',
    python_callable=closed_month_update,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# Define task dependencies
start_extract >> conditional_upload_files_task >> closed_month_update_task >> end_extraction
