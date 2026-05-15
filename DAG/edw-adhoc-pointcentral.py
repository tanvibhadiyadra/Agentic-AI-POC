import logging
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from custom.common.email_alert import email_alert
import paramiko
from io import BytesIO
from stat import S_ISREG
from airflow.configuration import conf
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from custom.common.email_alert import email_on_success
import pendulum
from custom.common.snowflake_audit import snowflake_audit
from airflow.models import Variable
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-adhoc-pointcentral-smarthomes',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='05 09 * * *',
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    client = aws_utility.create_client('ssm')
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


def pointcentral_files_upload():
    s3_client = aws_utility.create_client('s3')
    s3_bucket = Variable.get('edw_s3_bucket')
    username = _get_ssm_value('/edw/users/pointcentral/username')
    password = _get_ssm_value('/edw/users/pointcentral/password')
    host = _get_ssm_value('/edw/users/pointcentral/host')
    port = 22

    # Create a Transport object
    transport = paramiko.Transport((host, port))

    # Connect to a Transport server
    transport.connect(username=username, password=password)

    # Create an SFTP client
    with paramiko.SFTPClient.from_transport(transport) as sftp:

        # change to a subdirectory if required
        sftp.chdir('/aws-transfer-s-cf3c7873dbea4a60b-shared-services-invh/pointcentral/ADC_Reports/API_Payloads/')

        for entry in sftp.listdir_attr(""):
            mode = entry.st_mode

            # we have a regular file, not a folder
            if S_ISREG(mode):
                pattern = 'SWAYdevs' + datetime.today().strftime('%Y-%m-%d')
                f = entry.filename
                if pattern in f:
                    with BytesIO() as data:
                        logging.info('Downloading file {0} from SFTP.. to S3'.format(f))

                        sftp.getfo(f, data)
                        data.seek(0)

                        s3_client.upload_fileobj(data, s3_bucket, 'edw-adhoc-loads/pointcentralsmarthomes/{0}'.format(f))
                        logging.info('Downloaded file from SFTP to s3')


def send_mail(Subject, body):
    msg = MIMEMultipart('alternative')
    obj = _get_smtp_obj()

    mime_body = MIMEText(body, 'html')
    msg.attach(mime_body)
    # send mail and close smtplib object connection
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
    logging.info(f"sending mail to {ALERT_TO}")
    msg['Subject'] = Subject
    msg['From'] = smtp_from
    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


def generate_html_table(errors):
    table_header = "<tr><th>File Name</th><th>Error</th></tr>"
    table_rows = "".join(f"<tr><td>{filename}</td><td>{error}</td></tr>" for filename, error in errors)
    return f"<table border='1'>{table_header}{table_rows}</table>"


def pointcentral_file_load():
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
    s3_bucket = Variable.get('edw_s3_bucket')
    s = snowflake_audit()
    edw_pointcentral_s3key = Variable.get('edw_pointcentral')
    logging.info(edw_pointcentral_s3key)

    try:
        # Creating a Snowflake connection
        cursor = SnowflakeCursor(params)
        logging.info('Snowflake connection is established')
    except Exception as e:
        logging.info("Error connecting to Snowflake:" + str(e))
    s3_client = aws_utility.create_client('s3')
    logging.info(f"s3 client is :{s3_client}")
    response = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=edw_pointcentral_s3key+"SWAYdevs")
    logging.info(response)
    if "Contents" in response:
        sorted_files = sorted(response["Contents"], key=lambda x: x["Key"])
        logging.info(sorted_files)
        issues_summary = []
        for file in sorted_files:
            pattern = 'SWAYdevs'
            logging.info(f"pattern is: {pattern}")
            filename = file['Key'].split('/')[2]
            logging.info(f"filename is :{filename}")
            key = edw_pointcentral_s3key + filename
            logging.info(f"key is {key}")

            if pattern in filename:
                response_size = s3_client.head_object(Bucket=s3_bucket, Key=key)
                archive_key = edw_pointcentral_s3key+"archive/" + str(filename.split('.')[0]) + '_IsProcessedOn'
                delete_key = edw_pointcentral_s3key+"failed/" + str(filename.split('.')[0]) + '_IsFailedOn'
                copy_source = {'Bucket': s3_bucket, 'Key': key}
                file_size = response_size['ContentLength']
                logging.info(f"file size is : {file_size}")
                dpf = filename.split("SWAYdevs")[1].split(".")[0]
                logging.info('Loading data into table')
                try:
                    s.start_audit(cursor, 'SP_POINTCENTRALSMARTHOMES', 'EDW_STAGING', dag.dag_id, 'pointcentral_file_load')
                    cursor.execute("CALL {database}.{schema}.SP_POINTCENTRALSMARTHOMES('{dpf}');".format(dpf=dpf, database=database, schema=schema))
                    logging.info('SP_POINTCENTRALSMARTHOMES has been executed')
                    row_count = cursor.fetchone()
                    logging.info(row_count)
                    row_count = int(str(row_count).replace("('", "").replace("',)", ""))
                    logging.info(row_count)
                    if row_count > 0:
                        currentDT = datetime.now()
                        newfile = archive_key + currentDT.strftime("%Y%m%d%H%M%S")+'.json'
                        s3_client.copy_object(CopySource=copy_source, Bucket=s3_bucket, Key=newfile)
                        s3_client.delete_object(Bucket=s3_bucket, Key=key)
                        logging.info('File archived')
                    elif row_count == 0:
                        if file_size > 0:
                            issues_summary.append((filename, f"{filename} may have unexpected characters. Please process this file manually and move it to archive location."))
                            currentDT = datetime.now()
                            newfile = delete_key + currentDT.strftime("%Y%m%d%H%M%S")+'.json'
                            s3_client.copy_object(CopySource=copy_source, Bucket=s3_bucket, Key=newfile)
                            s3_client.delete_object(Bucket=s3_bucket, Key=key)
                        elif file_size == 0:
                            issues_summary.append((filename, f"{filename} is empty file of 0 KB size"))
                            currentDT = datetime.now()
                            newfile = delete_key + currentDT.strftime("%Y%m%d%H%M%S")+'.json'
                            s3_client.copy_object(CopySource=copy_source, Bucket=s3_bucket, Key=newfile)
                            s3_client.delete_object(Bucket=s3_bucket, Key=key)
                except Exception as e:
                    logging.info("Error Executing the stored procedure:" + str(e))
                    issues_summary.append((filename, f"Error: Failed to process {filename} - {str(e)}"))
                    currentDT = datetime.now()
                    newfile = delete_key + currentDT.strftime("%Y%m%d%H%M%S")+'.json'
                    s3_client.copy_object(CopySource=copy_source, Bucket=s3_bucket, Key=newfile)
                    s3_client.delete_object(Bucket=s3_bucket, Key=key)

    if len(issues_summary) > 0:
        list = generate_html_table(issues_summary)
        Subject = f"PointCentral Files Has Not Been Processed for today's run in ({env.upper()})"
        body = """\
                        <html>
                        <head></head>
                        <body>
                        <p>PointCentral files has not been processed on today's run, below are the errors.</p>
                        <br>
                        {0}
                        <p>The files has been moved to Failed location and the remaining files has been processed.</p>
                        </body>
                        </html>
                        """.format(list)
        send_mail(Subject, body)


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

pointcentral_files_upload = PythonOperator(
    task_id='pointcentral_files_upload',
    python_callable=pointcentral_files_upload,
    provide_context=True,
    dag=dag
)

pointcentral_file_load = PythonOperator(
    task_id='pointcentral_file_load',
    python_callable=pointcentral_file_load,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow:
start_extract >> pointcentral_files_upload >> pointcentral_file_load >> end_extraction
