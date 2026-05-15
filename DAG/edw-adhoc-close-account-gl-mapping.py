import logging
from datetime import date, datetime
import io
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import boto3
import pandas as pd
import pendulum
import requests
from airflow import DAG
import pytz
from airflow.models import Variable
from airflow.operators.dummy import DummyOperator
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_utility import SnowflakeCursor, get_snowflake_engine
from airflow.configuration import conf
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from custom.common.aws_utility import aws_utility

# s3_bucket = Variable.get("edw_s3_bucket");  s3_prefix = Variable.get("edw_glmapping"),
# This DAG uses above 2 airflow variables
default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 4, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-adhoc-close-account-gl-mapping',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='0 3 * * *',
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


# get the snowflake related details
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


# Function to decide whether to upload file from SharePoint to S3 based on the 'flag' variable
def conditional_upload_file_from_sharepoint_to_s3():
    flag = Variable.get('sharepoint_ingestion_flag_closeaccountglmapping')  # default_var='no'
    if flag.lower() == 'yes':
        upload_file_from_sharepoint_to_s3()
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


def upload_file_from_sharepoint_to_s3():
    try:
        # Authenticate and get an access token
        client_id = _get_ssm_value('/edw/users/sharepoint/client_id')
        client_secret = _get_ssm_value('/edw/users/sharepoint/client_secret')
        tenant_id = _get_ssm_value('/edw/users/sharepoint/tenant_id')
        s3_bucket_name = Variable.get("edw_s3_bucket")
        drive_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJlLV2EdSF6ZTb7nMbGEIYkr'
        s3_key = 'EDWRawData/CloseAccountGL/'
        site_id = 'd6567a36-7081-4850-b012-5f662615041c'

        auth_url = f'https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token'
        data = {
            'grant_type': 'client_credentials',
            'client_id': client_id,
            'client_secret': client_secret,
            'scope': 'https://graph.microsoft.com/.default'
        }
        logging.info(data)
        logging.info(s3_bucket_name)
        logging.info(s3_key)
        response = requests.post(auth_url, data=data)
        access_token = response.json()['access_token']
        logging.info(access_token)

        children_url = f'https://graph.microsoft.com/v1.0/sites/{site_id}/drives/{drive_id}/root/children'

        headers = {
            'Authorization': f'Bearer {access_token}',
            'Content-Type': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        }
        logging.info(headers)
        response = requests.get(children_url, headers=headers)
        logging.info(response.status_code)
        logging.info(response)
        file_content = response.content
        file_content_json = response.json()['value']

        for element in enumerate(file_content_json):
            child_node = element[1]['name']
            file_url = f'https://graph.microsoft.com/v1.0/sites/{site_id}/drives/{drive_id}/root:/{child_node}:/content'
            logging.info(headers)
            response = requests.get(file_url, headers=headers)
            logging.info(response.status_code)
            logging.info(response)
            file_content = response.content
            s3 = boto3.client('s3')
            s3.put_object(Bucket=s3_bucket_name, Key=s3_key + child_node, Body=file_content)

        logging.info("text file uploaded to S3 successfully")

    except Exception as e:
        logging.error(f"Error occurred while uploading file to S3: {str(e)}")


def close_account_gl_mapping(**kwargs):

    s3_bucket = Variable.get("edw_s3_bucket")
    logging.info(s3_bucket)
    edw_glmapping = Variable.get("edw_glmapping")
    s3_prefix = edw_glmapping + 'closeaccount'
    logging.info(s3_prefix)
    s3_prefix_archive = edw_glmapping + "archive/"
    logging.info(s3_prefix_archive)
    today = str(date.today())
    datee = datetime.now(pytz.timezone('US/Central')).strptime(today, "%Y-%m-%d").date()
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    s3_client = _get_boto_client('s3')
    env = Variable.get("env")
    S3_BUCKET = s3_bucket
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
    # Retrieve the files in the bucket name
    response = s3_client.list_objects_v2(
        Bucket=S3_BUCKET,
        Prefix=s3_prefix
    )
    files = response.get("Contents")
    logging.info(files)
    if files:
        for file in files:
            # Truncate staging table
            cur.execute("TRUNCATE TABLE {database}.{schema}.CLOSEACCOUNTMAPPING".format(database=snf_database, schema=snf_schema))
            logging.info("CLOSEACCOUNTMAPPING table is truncated")
            cur_filename = file['Key']
            logging.info(cur_filename)

            # Read the CSV file in the Bucket
            obj = s3_client.get_object(Bucket=S3_BUCKET, Key=file['Key'])
            logging.info(obj)
            gl_data = pd.read_csv(io.BytesIO(obj['Body'].read()), sep='|')

            # Validate if the file has only 4 columns or not.
            if len(gl_data.columns) != 4:
                obj = _get_smtp_obj()
                smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                ALERT_TO = Variable.get('EDW_BI_ALERT_EMAIL')
                environment = env.upper()
                msg = MIMEMultipart('alternative')
                smtp_body = """\
                <html>
                <head></head>
                <body>
                <p>The GL Data was not updated correctly and has
                format issues for {0}. Please check file and let
                us know.</p>
                <br>
                </body>
                </html>
                """.format(datetime.today().strftime('%Y-%m-%d'))
                msg['Subject'] = f"Close_Account_GL_Mapping file has format issues in {environment}"
                msg['From'] = smtp_from
                mime_body = MIMEText(smtp_body, 'html')
                msg.attach(mime_body)
                obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
                obj.quit()

            else:
                # Fetch the columns and adjust the names accordingly
                # Convert specific columns to string type
                gl_data[['Account Code', 'Account Name', 'EDW Mapping']] = gl_data[['Account Code', 'Account Name', 'EDW Mapping']].astype(str)

                # Rename columns
                gl_data.rename(columns={'Account Code': 'ACCOUNTCD',
                                        'Account Name': 'ACCOUNTNAME',
                                        'Current Mapping': 'CURRENTMAPPING',
                                        'EDW Mapping': 'EDWMAPPING'}, inplace=True)
                logging.info('Renaming of Columns is done')

                # Load file to Staging table in Snowflake
                sf_conn = get_snowflake_engine(snf_params)
                logging.info('snowflake cursor is opened')
                db_schema = f"{snf_database}.EDW_STAGING"
                gl_data.to_sql(name='CLOSEACCOUNTMAPPING', schema=db_schema, con=sf_conn,
                               index=False, if_exists='append', chunksize=10000, method='multi')

                # Delete NULL rows in Staging table
                s = snowflake_audit()
                logging.info('Delete rows in Staging tables')
                s.start_audit(cur, 'CLOSEACCOUNTMAPPING', 'EDW_STAGING',
                              dag.dag_id, 'delete_data')
                cur.execute("DELETE FROM {database}.EDW_STAGING.CLOSEACCOUNTMAPPING WHERE "
                            "((ACCOUNTCD IS NULL OR ACCOUNTCD = '') AND "
                            "(ACCOUNTNAME IS NULL OR ACCOUNTNAME = '') AND "
                            "(CURRENTMAPPING IS NULL OR CURRENTMAPPING = '') AND "
                            "(EDWMAPPING IS NULL OR EDWMAPPING = ''))".format(database=snf_database))
                logging.info('Rows deleted from Staging table')
                logging.info(cur.fetchone()[0])

                # Validate for any NULL or Empty fields
                cur.execute("SELECT TOP 1 CASE WHEN SUM(ISDATANULL) = 0 THEN 0 "  # 0 indicates error
                            "ELSE 1 "  # 1 indicates ok
                            "END "
                            "FROM (SELECT CASE WHEN (ACCOUNTCD IS NOT NULL AND ACCOUNTCD != '') AND "
                            "(ACCOUNTNAME IS NOT NULL AND ACCOUNTNAME != '') AND "
                            "(CURRENTMAPPING IS NOT NULL AND CURRENTMAPPING != '') AND "
                            "(EDWMAPPING IS NOT NULL AND EDWMAPPING != '') THEN 1 ELSE 0 END AS ISDATANULL "
                            "FROM {database}.EDW_STAGING.CLOSEACCOUNTMAPPING)".format(database=snf_database))
                op1 = cur.fetchone()[0]
                if op1 == 0:
                    obj = _get_smtp_obj()
                    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                    ALERT_TO = Variable.get('EDW_BI_ALERT_EMAIL')
                    environment = env.upper()
                    msg = MIMEMultipart('alternative')
                    smtp_body = """\
                    <html>
                    <head></head>
                    <body>
                    <p>There are NULL or Empty values in the
                    Source file {1} for today {0}. Please check and
                    let us know.</p>
                    <br>
                    </body>
                    </html>
                    """.format(datetime.today().strftime('%Y-%m-%d'), cur_filename)
                    msg['Subject'] = f"Close_Account_GL_Mapping file has Null or Empty values in {environment} file"
                    msg['From'] = smtp_from
                    mime_body = MIMEText(smtp_body, 'html')
                    msg.attach(mime_body)
                    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
                    obj.quit()

                else:
                    # Update final Staging GL Account table
                    logging.info('Update rows in GL-Account table')
                    s.start_audit(cur, 'STAGE_GENERALLEDGERACCOUNT', 'EDW_STAGING',
                                  dag.dag_id, 'update_data')
                    cur.execute("UPDATE {database}.EDW_STAGING.STAGE_GENERALLEDGERACCOUNT gl "
                                "SET ParentCD = REPLACE(EDWMAPPING, CHAR(9), ''), "
                                "UPDATEDATETIME = CONVERT_TIMEZONE('America/Los_Angeles', 'America/Chicago', CAST(CURRENT_TIMESTAMP() AS TIMESTAMP_NTZ(9)))"
                                "FROM {database}.EDW_STAGING.CLOSEACCOUNTMAPPING cam "
                                "WHERE gl.AccountCD = cam.ACCOUNTCD AND gl.AccountName = cam.ACCOUNTNAME".format(database=snf_database))
                    logging.info('Rows updated from Staging table')
                    logging.info(cur.fetchone()[0])

                    # Validate ParentCD was updated
                    cur.execute("SELECT TOP 1 CASE WHEN SUM(ISUPDATED) = 0 THEN 0 "  # 0 indicates error
                                "ELSE 1 "  # 1 indicates ok
                                "END "
                                "FROM (SELECT CASE WHEN SGL.PARENTCD <> '00000-Unmapped Accounts' THEN 1 ELSE 0 END AS ISUPDATED "
                                "FROM {database}.EDW_STAGING.STAGE_GENERALLEDGERACCOUNT SGL "
                                "JOIN {database}.EDW_STAGING.CLOSEACCOUNTMAPPING CA ON SGL.ACCOUNTCD = CA.ACCOUNTCD)".format(database=snf_database))
                    op2 = cur.fetchone()[0]
                    if op2 == 0:
                        obj = _get_smtp_obj()
                        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                        ALERT_TO = Variable.get('EDW_BI_ALERT_EMAIL')
                        environment = env.upper()
                        msg = MIMEMultipart('alternative')
                        smtp_body = """\
                        <html>
                        <head></head>
                        <body>
                        <p>GL Data (ParentCd) was not updated correctly.
                        Please check for today {0}.</p>
                        <br>
                        </body>
                        </html>
                        """.format(datetime.today().strftime('%Y-%m-%d'))
                        msg['Subject'] = f"GL Data (ParentCD) was incorrectly updated in {environment}"
                        msg['From'] = smtp_from
                        mime_body = MIMEText(smtp_body, 'html')
                        msg.attach(mime_body)
                        obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
                        obj.quit()

                    else:
                        # Create a Soucre Dictionary that Specifies Bucket Name
                        # and Key Name of the Object to Be Copied
                        copy_source = {'Bucket': S3_BUCKET, 'Key': cur_filename}
                        cp_key = f"{s3_prefix_archive}"
                        logging.info(cp_key)
                        s3_client.copy_object(CopySource=copy_source, Bucket=S3_BUCKET,
                                              Key=cp_key + 'close_account' + today + '.txt')
                        logging.info('File is processed, renamed & archived')

                        # Delete the File After Copying to the Archive Dir
                        s3_client.delete_object(Bucket=S3_BUCKET, Key=cur_filename)
                        logging.info('Original File is deleted')

                        # Send Success email
                        obj = _get_smtp_obj()
                        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                        ALERT_TO = Variable.get('EDW_BI_ALERT_EMAIL')
                        environment = env.upper()
                        msg = MIMEMultipart('alternative')
                        smtp_body = """\
                        <html>
                        <head></head>
                        <body>
                        <p>GL Data was updated successfully for today.</p>
                        <br>
                        </body>
                        </html>
                        """
                        msg['Subject'] = f"Close Account GL Data file has been successfully updated for today in {environment}"
                        msg['From'] = smtp_from
                        mime_body = MIMEText(smtp_body, 'html')
                        msg.attach(mime_body)
                        obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
                        obj.quit()

    else:
        objects = s3_client.list_objects_v2(Bucket=S3_BUCKET,
                                            Prefix=f"{s3_prefix_archive}")
        if datee.day > 27:
            op = False
            for o in objects["Contents"]:
                if str(o["LastModified"].date()) == str(datee):
                    op = True
                    logging.info('Todays file already processed and in Archive')
                    break
            if not op:
                obj = _get_smtp_obj()
                smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                ALERT_TO = Variable.get('EDW_BI_ALERT_EMAIL')
                environment = env.upper()
                msg = MIMEMultipart('alternative')
                smtp_body = """\
                <html>
                <head></head>
                <body>
                <p>Close_Account_GL_Mapping file has not received for
                today - {0}.</p>
                <br>
                </body>
                </html>
                """.format(datetime.today().strftime('%Y-%m-%d'))
                msg['Subject'] = f"Close_Account_GL_Mapping file has not been received for today in {environment}"
                msg['From'] = smtp_from
                mime_body = MIMEText(smtp_body, 'html')
                msg.attach(mime_body)
                obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
                obj.quit()


start_extract = DummyOperator(task_id='start_extract', dag=dag)

close_account_gl_mapping = PythonOperator(
    task_id='close_account_gl_mapping',
    python_callable=close_account_gl_mapping,
    provide_context=True,
    dag=dag)

conditional_upload_files_task = PythonOperator(
    task_id='conditional_upload_file_from_sharepoint_to_s3',
    python_callable=conditional_upload_file_from_sharepoint_to_s3,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(task_id='end_extraction', dag=dag)

start_extract >> conditional_upload_files_task >> close_account_gl_mapping >> end_extraction
