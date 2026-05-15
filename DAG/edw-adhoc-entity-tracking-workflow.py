from airflow import DAG
from airflow.operators.python_operator import PythonOperator, BranchPythonOperator
from airflow.operators.dummy_operator import DummyOperator
from custom.common.aws_utility import aws_utility
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
import boto3
from airflow.configuration import conf
import logging
from custom.common.email_alert import email_alert
from datetime import date, timedelta, datetime
import traceback
import smtplib
import json
from airflow.models import Variable
from io import StringIO
from pandas import DataFrame
import pandas as pd


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 3
}


dag = DAG(
    'edw-adhoc-entity-tracking-workflow',
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert
)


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
            f"EDWRawData/GLMAPPINGTOENTITYREPORTINGRULE/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def check_gl_detail_refresh():
    gldetail_fullload_params = Variable.get("gldetail_load_params",
                                            default_var={},
                                            deserialize_json=True)
    day_of_month = gldetail_fullload_params.get('day_of_month_for_full_load')
    yardi_source_schema = Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")
    if yardi_source_schema == "YARDI_DBO":
        current_day = datetime.now().day
        if int(current_day) < min(day_of_month):
            logging.info("Waiting for GL Full Refresh to Finish!")
        else:
            logging.info("Current Day Greater Than GL Full Refresh Day")
            return 'check_if_file_exists'
    else:
        logging.info("Yardi Source Schema is not YARDI_DBO, skipping GL Detail Refresh Check")
        return 'check_if_file_exists'


def check_if_file_exists():
    bucket = Variable.get('edw_s3_bucket')
    prefix = Variable.get('entitytracking_glaccountmappingfile_prefix')
    logging.info(prefix)
    s3_client = boto3.client('s3', region_name='us-east-1')
    cur_filename = prefix + 'GLMAPPINGTOENTITYREPORTINGRULE.csv'
    response = s3_client.list_objects_v2(Bucket=bucket, Prefix=cur_filename)
    logging.info(response)
    if 'Contents' not in response:
        logging.info("File Doesn't exist")
    else:
        logging.info("File Exists")
        return 'load_mappingaccounts'


def load_mappingaccounts():
    sf_secret = get_snowflake_info()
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
    s = snowflake_audit()
    logging.info('Starting copy from S3 to snowflake')
    s.start_audit(cur, 'GLMAPPINGTOENTITYREPORTINGRULE', snf_schema, dag.dag_id, 'copy_data')
    truncate_query = "TRUNCATE TABLE  {database}.{schema}.GLMAPPINGTOENTITYREPORTINGRULE;".format(database=snf_database, schema=snf_schema)
    cur.execute(truncate_query)
    logging.info('Table glaccountrenumber is truncated')
    stage = Variable.get('edw_rawdata_stage')
    copy_query = "COPY INTO {database}.{schema}.GLMAPPINGTOENTITYREPORTINGRULE FROM (SELECT $2 AS ACCOUNTCODE, \
                    $3 AS ACCOUNTDESCRIPTION, $4 AS RULECODE, \
                    CONVERT_TIMEZONE('America/Los_Angeles', 'America/Chicago', CURRENT_TIMESTAMP()::timestamp_ntz) AS W_INSERTDATETIME, \
                    CONVERT_TIMEZONE('America/Los_Angeles', 'America/Chicago', CURRENT_TIMESTAMP()::timestamp_ntz) AS W_UPDATEDATETIME, \
                FROM @{database}.{schema}.{stage}/GLMAPPINGTOENTITYREPORTINGRULE/GLMAPPINGTOENTITYREPORTINGRULE.csv \
                (file_format => 'CSV_DELIMITED_FORMAT_QUOTES'))".format(database=snf_database, schema=snf_schema, stage=stage)
    logging.info(copy_query)
    cur.execute(copy_query)
    res = cur.fetchall()
    logging.info(res)
    logging.info("GL Mapping Accounts Loaded Successfully!")
    s.end_success_audit(res)
    cur.close()


def load_entitytrackingdata():
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['snf_warehouse'],
              'database': sf_secret['snf_database'],
              'schema': sf_secret['snf_schema'],
              'snowflake_role': sf_secret['snf_role']
              }
    snf_database = sf_secret['snf_database']
    snf_schema = sf_secret['snf_schema']
    yardi_source_schema = Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")

    cur = SnowflakeCursor(params)
    s = snowflake_audit()
    bucket = Variable.get('edw_s3_bucket')
    prefix = Variable.get('entitytracking_glaccountmappingfile_prefix')
    logging.info(prefix)
    s3_client = boto3.client('s3', region_name='us-east-1')
    cur_filename = prefix + 'GLMAPPINGTOENTITYREPORTINGRULE.csv'
    s.start_audit(cur, 'GLMAPPINGTOENTITYREPORTINGRULE', snf_schema, dag.dag_id, 'copy_data')
    load_query = "CALL {database}.{schema}.SP_LOAD_ENTITYTRACKINGWITHFINANCIAL('{yardi_source_schema}')".format(database=snf_database, schema=snf_schema, yardi_source_schema=yardi_source_schema)
    logging.info(load_query)
    cur.execute(load_query)
    res = cur.fetchall()
    logging.info(res)
    copy_source = {'Bucket': bucket, 'Key': cur_filename}
    cp_key = prefix + "archive/run_date=" + str(date.today()) + "/"
    s3_client.copy_object(CopySource=copy_source, Bucket=bucket, Key=cp_key + 'GLMAPPINGTOENTITYREPORTINGRULE.csv')
    logging.info('File is processed, renamed & archived')
    s3_client.delete_object(Bucket=bucket, Key=cur_filename)
    logging.info('Original File is deleted')
    s.end_success_audit(res)
    cur.close()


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


def send_email(audit_data):
    '''This function helps in sending mail for unmapped GL Accounts.'''
    todays_date = date.today()
    date_formatted = todays_date.strftime("%Y_%d_%m")
    filename = "UnMappedGLAccountsForEntityTracking" + date_formatted + ".csv"
    message = 'Please find the excel attached with the Unmapped GL Accounts For Entity Tracking.'

    obj = _get_smtp_obj()
    alert_to = Variable.get("entitytracking_unmappedglaccounts_dl", deserialize_json=True)
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    env = Variable.get('env').upper()
    subject = f'Entity Tracking - Unmapped GL Accounts File in {env} for {date_formatted}.'

    # create MIME object
    msg = MIMEMultipart()
    smtp_body = """
        <html>
        <head></head>
        <body>
        <p>Hello Team,</p>
        <p>{message}</p>
        </body>
        </html>
        """.format(message=message)

    msg['From'] = smtp_from
    msg['Subject'] = f"{subject} in {env}"
    mime_body = MIMEText(smtp_body, 'html')
    msg.attach(mime_body)

    textstream = StringIO()
    audit_data.to_csv(textstream, index=False)
    msg.attach(MIMEApplication(textstream.getvalue(), Name=filename))

    obj.sendmail(to_addrs=alert_to, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()
    logging.info("Mail Sent")


def send_unmapped_accounts():
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['snf_warehouse'],
              'database': sf_secret['snf_database'],
              'schema': sf_secret['snf_schema'],
              'snowflake_role': sf_secret['snf_role']
              }
    snf_database = sf_secret['snf_database']
    snf_schema = sf_secret['snf_schema']

    snowflake_cur = SnowflakeCursor(params)
    env = Variable.get('env').upper()
    snf_database = sf_secret['snf_database']
    snf_schema = sf_secret['snf_schema']
    yardi_source_schema = Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")
    if yardi_source_schema == "YARDI_DBO":
        zone = "RZ"
    else:
        zone = "RCZ"
    get_batch_sql = "SELECT DISTINCT A.SCODE AS ACCOUNTCODE, A.SDESC AS ACCOUNTDESCRIPTION \
                        FROM {env}_{zone}.{yardi_source_schema}.PROPERTY P \
                        INNER JOIN {env}_{zone}.{yardi_source_schema}.GLDETAIL D ON P.HMY = D.HPROP \
                        INNER JOIN {env}_{zone}.{yardi_source_schema}.TRANS TR ON TR.HMY = D.HTRAN \
                        INNER JOIN {env}_{zone}.{yardi_source_schema}.ACCT A ON A.HMY = D.HACCT \
                        WHERE NOT EXISTS (SELECT 1 FROM {database}.{schema}.GLMAPPINGTOENTITYREPORTINGRULE G \
                        WHERE TRIM(G.ACCOUNTCODE) = TRIM(A.SCODE))".format(env=env, database=snf_database, schema=snf_schema, zone=zone, yardi_source_schema=yardi_source_schema)
    logging.info(get_batch_sql)
    snowflake_cur.execute(get_batch_sql)
    pd.set_option('display.max_colwidth', 0)
    audit_data = DataFrame(snowflake_cur.fetchall(), columns=[
        i[0] for i in snowflake_cur.description()])

    if len(audit_data) > 0:
        send_email(audit_data)
        logging.info("Some issues have been found in data, mail sent!")


start = DummyOperator(
    task_id='start',
    dag=dag
)

load_glmappingaccounts = PythonOperator(
    task_id='load_mappingaccounts',
    python_callable=load_mappingaccounts,
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

send_unmapped_glaccounts = PythonOperator(
    task_id='send_unmapped_accounts',
    python_callable=send_unmapped_accounts,
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

file_exist_check = BranchPythonOperator(
    task_id='check_if_file_exists',
    python_callable=check_if_file_exists,
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

check_gldetail_full_refresh = BranchPythonOperator(
    task_id='check_gl_detail_refresh',
    python_callable=check_gl_detail_refresh,
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

load_entitytrackingfinancialdata = PythonOperator(
    task_id='load_entitytrackingdata',
    python_callable=load_entitytrackingdata,
    dag=dag, provide_context=True,
    on_failure_callback=handle_error
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

start >> check_gldetail_full_refresh >> file_exist_check >> load_glmappingaccounts >> load_entitytrackingfinancialdata >> send_unmapped_glaccounts >> end
