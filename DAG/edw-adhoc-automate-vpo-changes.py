from datetime import datetime
import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_on_success
import pendulum
import requests
from airflow.models import Variable
from custom.common.aws_utility import aws_utility


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 1, 4, tz="America/Chicago"),
    'provide_context': True,
    'retries': 3
}

dag = DAG(
    'edw-adhoc-automate-vpo-changes',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=1,
    schedule_interval='0 3 * * *',
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    ssm_client = boto3.client('ssm', region_name='us-east-1')
    response = ssm_client.get_parameter(Name=name, WithDecryption=True)
    return response['Parameter']['Value']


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


def upload_file_from_sharepoint_to_s3():
    try:
        # Authenticate and get an access token
        client_id = _get_ssm_value('/edw/users/sharepoint/client_id')
        client_secret = _get_ssm_value('/edw/users/sharepoint/client_secret')
        tenant_id = _get_ssm_value('/edw/users/sharepoint/tenant_id')
        s3_bucket_name = Variable.get("edw_s3_bucket")
        drive_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJkMbd_L1oaeTqHf7Kb5OZ2N'
        s3_key = 'edw-adhoc-loads/vpo_changes/'
        site_id = 'd6567a36-7081-4850-b012-5f662615041c'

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

        file_url = f'https://graph.microsoft.com/v1.0/sites/{site_id}/drives/{drive_id}/root:/VPO_CHANGES.csv:/content'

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

        s3 = boto3.client('s3')
        s3.put_object(Bucket=s3_bucket_name, Key=s3_key + 'VPO_CHANGES.csv', Body=file_content)

        logging.info("text file uploaded to S3 successfully")

    except Exception as e:
        logging.error(f"Error occurred while uploading file to S3: {str(e)}")


# Function to decide whether to upload file from SharePoint to S3 based on the 'flag' variable
def conditional_upload_file_from_sharepoint_to_s3():
    flag = Variable.get('sharepoint_ingestion_flag_vpochanges')  # default_var='no'
    if flag.lower() == 'yes':
        upload_file_from_sharepoint_to_s3()
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


def automate_vpo_changes():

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

    try:

        try:
            s.start_audit(cur, 'VPOCHANGE', snf_schema,
                          dag.dag_id, 'delete_data')
            cur.execute(
                "truncate table " + snf_database + "." + snf_schema + "." +
                "VPOCHANGE;")
            res = cur.fetchall()
            s.end_success_audit(res)
            logging.info(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            s.start_audit(cur, 'VPOCHANGE', snf_schema,
                          dag.dag_id, 'automate_vpo_changes')
            file_path = Variable.get("vpo_changes_file_path")
            cur.execute(
                "COPY INTO {database}.{schema}.VPOCHANGE(ReportingMarket,PreviousVPO,NewVPO) "
                "FROM @{database}.{schema}.{file_path} "
                "FILE_FORMAT = (FORMAT_NAME = {database}.{schema}.COMMA_DELIMITED_FORMAT) FORCE=TRUE".format(
                    database=snf_database, schema=snf_schema, file_path=file_path)
            )
            logging.info(cur.execute)
            res = cur.fetchall()
            s.end_success_audit(res)
            logging.info(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise err

        try:
            s.start_audit(cur, 'VPOCHANGE', snf_schema,
                          dag.dag_id, 'delete_data')
            cur.execute(
                "CALL " + snf_database + "." + snf_schema + "." +
                "SP_VPOCHANGE();")
            res = cur.fetchall()
            s.end_success_audit(res)
            logging.info(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise err

        cur.close()
    except Exception as e:
        print(e)


def archive_file():
    s3_client = boto3.client('s3', region_name='us-east-1')
    bucket = Variable.get('edw_s3_bucket')
    s3_vpo_changes_file_path = Variable.get('s3_vpo_changes_file_path')
    file_path = Variable.get("vpo_changes_file_path")
    filename = file_path.strip().rsplit('/')[-1]
    s3_file_key = s3_vpo_changes_file_path + filename
    s3_archive_file_key = s3_vpo_changes_file_path + 'archive/' + filename.replace('.csv', '')
    logging.info(s3_file_key)
    logging.info(s3_archive_file_key)
    try:
        s3_client.head_object(Bucket=bucket, Key=s3_file_key)
        copy_source = {'Bucket': bucket, 'Key': s3_file_key}
        newfile = s3_archive_file_key + '_' + datetime.now().strftime("%Y%m%d_%H_%M_%S") + '.csv'
        s3_client.copy_object(CopySource=copy_source, Bucket=bucket, Key=newfile)
        s3_client.delete_object(Bucket=bucket, Key=s3_file_key)
        logging.info('File archived')
    except Exception:
        logging.info('No VPO file available.')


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

automate_vpo_changes = PythonOperator(
    task_id='automate_vpo_changes',
    python_callable=automate_vpo_changes,
    provide_context=True,
    dag=dag
)

archive_file = PythonOperator(
    task_id='archive_file',
    python_callable=archive_file,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow
start_extract >> conditional_upload_files_task >> automate_vpo_changes >> archive_file >> end_extraction
