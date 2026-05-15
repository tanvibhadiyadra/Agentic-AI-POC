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
import pendulum


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2025, 9, 10, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-ondemand-same-store-budget-list',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)

# get boto3 client for required service


def _get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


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


def staging_samestorebudgetlist():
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
    edw_samestorebudgetlist = Variable.get('edw_samestorebudgetlist')
    logging.info(edw_samestorebudgetlist)

    # Retrieve the files in the bucket name
    response = s3_client.list_objects_v2(
        Bucket=S3_BUCKET,
        Prefix=edw_samestorebudgetlist + "UnifiedSameStore_Budget")
    files = response.get("Contents")
    logging.info(files)
    if files:
        for file in files:
            cur_filename = file['Key']
            logging.info(cur_filename)
            today = str(date.today())
            s = snowflake_audit()
            s.start_audit(cur, 'UnifiedSameStore_Budget', snf_schema, dag.dag_id, 'insert_data')
            # Calling the Stored Proc which will Merge the stagingnal table
            cur.execute(
                "CALL {database}.{schema}.SP_STAGING_UNIFIEDSAMESTOREFILE()".format(database=snf_database, schema=snf_schema))
            logging.info('SP_STAGING_UNIFIEDSAMESTOREFILE is executed')
            res = cur.fetchall()
            s.end_success_audit(res)
            s.start_audit(cur, 'UnifiedSameStore_Budget_Fact', snf_schema, dag.dag_id, 'insert_data')
            # Calling the Stored Proc which will Merge the final EDW table
            cur.execute(
                "CALL {database}.EDW.SP_FACTHISTORICALSAMESTOREPROPERTYGROUPMAPBUDGETUPDATE()".format(database=snf_database))
            logging.info('SP_FACTHISTORICALSAMESTOREPROPERTYGROUPMAPBUDGETUPDATE is executed')
            res = cur.fetchall()
            s.end_success_audit(res)

            # Create a Soucre Dictionary that Specifies Bucket Name
            # and Key Name of the Object to Be Copied

            copy_source = {'Bucket': S3_BUCKET, 'Key': cur_filename}
            cp_key = edw_samestorebudgetlist + 'archive/'
            logging.info("cp_key: " + cp_key)  # Check if cp_key is correctly formatted
            copied_filename = cp_key + 'UnifiedSameStore_Budget_processed' + today + '.txt'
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
            <p>UnifiedSameStore_Budget file has been processed for today: {0}.</p>
            <br>
            </body>
            </html>
            """.format(datetime.today().strftime('%Y-%m-%d'))
            msg['Subject'] = f"UnifiedSameStore_Budget file \
            has been processed for today in {environment}"
            msg['From'] = smtp_from
            mime_body = MIMEText(smtp_body, 'html')
            msg.attach(mime_body)
            # send mail and close smtplib object connection
            obj.sendmail(to_addrs=ALERT_TO,
                         from_addr=smtp_from, msg=msg.as_string())
            obj.quit()
    else:
        logging.info("No files found. Skipping the processing.")


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

staging_samestorebudgetlist = PythonOperator(
    task_id='staging_samestorebudgetlist',
    python_callable=staging_samestorebudgetlist,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow
start_extract >> staging_samestorebudgetlist >> end_extraction
