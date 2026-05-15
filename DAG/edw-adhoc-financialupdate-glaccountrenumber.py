from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from airflow.models import Variable
import logging
from datetime import date, timedelta
import pendulum
import requests
from custom.common.aws_utility import aws_utility

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'edw-adhoc-financialupdate-for-glaccountrenumber',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 3 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=180),
    on_failure_callback=email_alert
)
# this dag uses Variable.get('glaccount_renumber_stage')
# Variable.get('edw_s3_bucket')
# edw_glaccountrenumber = Variable.get('edw_glaccountrenumber')


def _get_ssm_value(name):
    client = aws_utility.create_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
    return value


def upload_file_from_sharepoint_to_s3():
    client_id = _get_ssm_value('/edw/users/sharepoint/client_id')
    client_secret = _get_ssm_value('/edw/users/sharepoint/client_secret')
    tenant_id = _get_ssm_value('/edw/users/sharepoint/tenant_id')
    drive_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJn4UVX7nffxRK8ntLQ88sxl'
    s3_bucket_name = Variable.get('edw_s3_bucket')
    s3_key = "EDWRawData/GLAccountRenumber/GLAccountRenumberfile/"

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
        file_url = f'https://graph.microsoft.com/v1.0/drives/{drive_id}/items/root:/GLAccountRenumber.txt:/content'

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

        logging.info(s3_bucket_name)
        logging.info(s3_key)
        s3_client = aws_utility.create_client('s3')
        s3_client.put_object(Bucket=s3_bucket_name, Key=s3_key + 'GLAccountRenumber.txt', Body=file_content)
        logging.info(s3_client)

        logging.info("text file uploaded to S3 successfully")

    except Exception as e:
        logging.error(f"Error occurred while uploading file to S3: {str(e)}")


def load_glaccountrenumber():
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
    snf_database = params['database']
    snf_schema = params['schema']
    s = snowflake_audit()
    cur = SnowflakeCursor(params)
    bucket = Variable.get('edw_s3_bucket')
    edw_glaccountrenumber = Variable.get('edw_glaccountrenumber')
    prefix = edw_glaccountrenumber + "GLAccountRenumberfile/"
    logging.info(prefix)
    s3_client = aws_utility.create_client('s3')

    response = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    logging.info(response.get("Contents"))
    files = response.get("Contents")
    if files:
        for file in files:
            cur_filename = file['Key']
            logging.info(cur_filename)
            logging.info('Starting copy from S3 to snowflake')
            s.start_audit(cur, 'GLAccountRenumber', snf_schema, dag.dag_id, 'copy_data')
            truncate_query = "TRUNCATE TABLE  {database}.{schema}.GLAccountRenumber;".format(database=snf_database, schema=snf_schema)
            cur.execute(truncate_query)
            logging.info('Table glaccountrenumber is truncated')
            seq_query = "CREATE or REPLACE SEQUENCE {database}.{schema}.GLAccountRenumber_ID START 1 INCREMENT 1".format(database=snf_database, schema=snf_schema)
            cur.execute(seq_query)
            logging.info('Sequence GLAccountRenumber_ID is generated')
            stage = Variable.get('edw_glaccount_renumber_stage')
            copy_query = "COPY INTO {database}.{schema}.glaccountrenumber(ID,OldGLAccountNumber,NewGLAccountNumber,AllOldGL,AllNewGL) FROM \
                             (select {database}.{schema}.GLAccountRenumber_ID.nextval,$1,$2,$1,$2 from @{database}.{schema}.{stage}) " \
                             "File_Format = (FORMAT_NAME = {database}.{schema}.PIPE_DELIMITED_FILES_FORMAT) FORCE=TRUE".format(
                             database=snf_database, schema=snf_schema, stage=stage)
            logging.info(copy_query)
            cur.execute(copy_query)
            res = cur.fetchall()
            logging.info(res)
            copy_source = {'Bucket': bucket, 'Key': cur_filename}
            cp_key = edw_glaccountrenumber + "archive/"
            s3_client.copy_object(CopySource=copy_source, Bucket=bucket, Key=cp_key + 'GLAccountRenumber_' + str(date.today()) + '.txt')
            logging.info('File is processed, renamed & archived')
            s3_client.delete_object(Bucket=bucket, Key=cur_filename)
            logging.info('Original File is deleted')
            update_query = "UPDATE {database}.{schema}.glaccountrenumber \
                SET AllOldGL = (SELECT LISTAGG(OldGLAccountNumber, ',') WITHIN GROUP (ORDER BY OldGLAccountNumber) FROM {database}.{schema}.glaccountrenumber), \
                AllNewGL = (SELECT LISTAGG(NewGLAccountNumber, ', ') WITHIN GROUP (ORDER BY NewGLAccountNumber) FROM {database}.{schema}.glaccountrenumber) \
                WHERE ID = 1;".format(database=snf_database, schema=snf_schema)
            yardi_source_schema = Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")
            cur.execute(update_query)
            call_procedure = " Call  {database}.{schema}.SP_UPDATE_GLACCOUNTRENUMBER('{yardi_source_schema}')".format(database=snf_database, schema=snf_schema, yardi_source_schema=yardi_source_schema)
            cur.execute(call_procedure)
            s.end_success_audit(res)
            cur.close()


# Function to decide whether to upload file from SharePoint to S3 based on the 'flag' variable:
def conditional_upload_file_from_sharepoint_to_s3():
    flag = Variable.get('sharepoint_ingestion_flag_financialupdateglaccountrenumber')  # default_var='no'
    if flag.lower() == 'yes':
        upload_file_from_sharepoint_to_s3()
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


load_glaccountrenumber = PythonOperator(
    task_id='load_glaccountrenumber',
    python_callable=load_glaccountrenumber,
    dag=dag,
    on_failure_callback=email_alert
)

conditional_upload_files_task = PythonOperator(
    task_id='conditional_upload_file_from_sharepoint_to_s3',
    python_callable=conditional_upload_file_from_sharepoint_to_s3,
    provide_context=True,
    dag=dag
)

start_load = DummyOperator(
    task_id='start_load',
    dag=dag,
    on_failure_callback=email_alert
)

dummy_load = DummyOperator(
    task_id='dummy_load',
    dag=dag,
    on_failure_callback=email_alert
)

start_load >> conditional_upload_files_task >> load_glaccountrenumber >> dummy_load
