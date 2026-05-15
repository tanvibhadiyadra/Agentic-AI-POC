import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from custom.common.email_alert import email_alert, email_on_success
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from io import BytesIO
import paramiko
import zipfile
from airflow.models import Variable
import pendulum
import logging

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-adhoc-conservicepir',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


def get_ssm_value(name):
    ssm_client = boto3.client('ssm', region_name='us-east-1')
    response = ssm_client.get_parameter(Name=name, WithDecryption=True)
    return response['Parameter']['Value']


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


def staging_conservicePIR(**kwargs):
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
    yardi_source_schema = Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")
    cursor = SnowflakeCursor(snf_params)
    logging.info(snf_params)
    s = snowflake_audit()
    s.start_audit(cursor, 'CONSERVICENEWCOPIR', 'EDW_STAGING', dag.dag_id, 'staging_conservicePIR')
    cursor.execute("call {database}.{schema}.SP_CONSERVICE_PIR('{yardi_source_schema}')".format(database=snf_database, schema=snf_schema, yardi_source_schema=yardi_source_schema))

    filepath = '@STG_EDW_RAWDATA_DNA' + '/' + Variable.get('edw_conservice_path') + 'PropertyInfoReport_NewCo_' + datetime.now().strftime('%m_%d_%Y')+'.csv'

    query = (
        'COPY INTO {filepath} '
        'FROM (SELECT Property AS "Property", "Property Status" AS "Property Status", "Acquired Date" AS "Acquired Date", '
        '"Acquired Status" AS "Acquired Status", Address AS "Address", City AS "City", State AS "State", Zipcode AS "Zipcode", '
        'County AS "County", "Acquisition Company" AS "Acquisition Company", "Property Manager" AS "Property Manager", '
        '"Unit Status" AS "Unit Status", "Resident Status" AS "Resident Status", "MoveOut Date" AS "MoveOut Date", '
        '"Disposition Date" AS "Disposition Date", "Disposition Type" AS "Disposition Type", "Property Type" AS "Property Type", '
        '"Lease Sign Date" AS "Lease Sign Date", "Section 8" AS "Section 8", "Bid type" AS "Bid Type", "MoveOut Reason" AS "MoveOut Reason", '
        '"Community Name" AS "Community Name", "Portfolio Classification" AS "Portfolio Classification" '
        'FROM {database}.{schema}.CONSERVICENEWCOPIR) '
        'FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = \',\' NULL_IF = (\'\') COMPRESSION = NONE FIELD_OPTIONALLY_ENCLOSED_BY = \'"\') '
        'SINGLE = TRUE HEADER = TRUE MAX_FILE_SIZE = 536870912 OVERWRITE = TRUE;'
    ).format(filepath=filepath, database=snf_database, schema=snf_schema)
    logging.info(query)
    cursor.execute(query)
    cursor.close()

    ftp_check = Variable.get('edw_conservice_ftp_check')
    if (ftp_check == 'YES'):
        upload_conservice_to_ftp()


def connect_to_sftp(hostname, username, password):
    transport = paramiko.Transport((hostname, 22))
    transport.connect(username=username, password=password)
    sftp = paramiko.SFTPClient.from_transport(transport)
    return sftp


def transfer_file(s3_bucket, s3_key, sftp, sftp_path):
    try:
        s3 = boto3.client('s3')
        with BytesIO() as tempf:
            s3.download_fileobj(s3_bucket, s3_key, tempf)
            tempf.seek(0)
            sftp.putfo(tempf, sftp_path)
    except Exception as e:
        logging.info(f'Error during SFTP transfer: {str(e)}')


def upload_conservice_to_ftp():
    try:
        s3_bucket = Variable.get("edw_s3_bucket")

        conservice_account = get_ssm_value('/edw/users/conservicepir/account')
        conservice_user = get_ssm_value('/edw/users/conservicepir/username')
        conservice_password = get_ssm_value('/edw/users/conservicepir/password')

        sftp = connect_to_sftp(conservice_account, conservice_user, conservice_password)
        logging.info("connected to ftp")
        newfilename = 'EDWRawData/' + Variable.get('edw_conservice_path') + 'PropertyInfoReport_NewCo_' + datetime.now().strftime('%m_%d_%Y')+'.csv'
        ftplandingpath = Variable.get("edw_conservice_ftplandingpath") + datetime.now().strftime('%m_%d_%Y')+'.csv'

        transfer_file(s3_bucket, newfilename, sftp, ftplandingpath)
        logging.info("uploaded csv file to ftp")
        upload_zipped_file_to_s3()
    except Exception as e:
        logging.info(f'Error: {str(e)}')


def zip_file(filecontent):
    zipped_buffer = BytesIO()
    with zipfile.ZipFile(zipped_buffer, 'w', zipfile.ZIP_DEFLATED) as zip_file:
        zip_file.writestr('PropertyInfoReport_NewCo_' + datetime.now().strftime('%m_%d_%Y') + '.csv', filecontent)
    zipped_buffer.seek(0)
    return zipped_buffer.read()


def upload_zipped_file_to_s3():
    try:
        s3_bucket = Variable.get("edw_s3_bucket")
        bucket = boto3.resource('s3').Bucket(s3_bucket)
        s3_key = 'EDWRawData/' + Variable.get('edw_conservice_path') + 'PropertyInfoReport_NewCo_' + datetime.now().strftime('%m_%d_%Y')+'.csv'
        filecontent = bucket.Object(s3_key).get()['Body'].read()
        zipped_content = zip_file(filecontent)
        new_s3_key = 'EDWRawData/' + Variable.get('edw_conservice_path') + 'Processed/PropertyInfoReport_NewCo_' + datetime.now().strftime('%m_%d_%Y') + '.zip'
        bucket.put_object(Key=new_s3_key, Body=zipped_content)
        logging.info("uploaded zipped file to s3")
    except Exception as e:
        logging.info(f'Error: {str(e)}')


start_extract = DummyOperator(task_id='start_extract', dag=dag)
staging_conservicePIR = PythonOperator(task_id='staging_conservicePIR', python_callable=staging_conservicePIR, dag=dag)
end_extraction = DummyOperator(task_id='end_extraction', dag=dag)

start_extract >> staging_conservicePIR >> end_extraction
