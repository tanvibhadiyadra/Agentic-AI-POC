import logging
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
from custom.common.snowflake_audit import snowflake_audit
import pendulum
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.models import Variable
from custom.common.aws_utility import aws_utility
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from datetime import datetime, timedelta


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 1, 4, tz="America/Chicago"),
    'provide_context': True,
    'retries': 3
}


dag = DAG(
    'edw-adhoc-propertytenanthistory',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
)


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    client = aws_utility.create_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
    return value


def load_config(db_suffix, schema):
    logging.info('Getting env info and snowflake variables')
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

    return params


def archive_property_tenant_files(**kwargs):
    env = Variable.get("env")
    s3_client = aws_utility.create_client("s3")

    bucket = f"datalake-data-and-analytics-{env.lower()}-invh"
    yesterday = (datetime.now() - timedelta(days=1)).strftime("%m.%d.%Y")

    base_paths = [
        "edw-adhoc-loads/"
        "Create_PropertyTenantHistory_CSV_Files_From_Yardi_For_IMG/"
        "PropertyTenantHistory/",
        "edw-adhoc-loads/"
        "Create_PropertyTenantHistory_CSV_Files_From_Yardi_For_IMG/"
        "PropertyTenantHistory_AllCodes/"
    ]

    for base_path in base_paths:
        archive_path = base_path + "archive/"

        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=base_path):
            for obj in page.get("Contents", []):
                key = obj["Key"]

                # Skip archive folder itself
                if "/archive/" in key:
                    continue

                # Only archive yesterday's files
                if yesterday in key and (key.endswith(".csv") or key.endswith(".xlsx")):
                    archive_key = archive_path + key.split("/")[-1]

                    logging.info(f"Archiving {key} → {archive_key}")

                    # Copy
                    s3_client.copy_object(
                        Bucket=bucket,
                        CopySource={"Bucket": bucket, "Key": key},
                        Key=archive_key
                    )

                    # Delete original
                    s3_client.delete_object(
                        Bucket=bucket,
                        Key=key
                    )

    logging.info("Yesterday's Property Tenant History files archived successfully")


def load_property_tenant_cam_history():
    snf_params = load_config('RZ', Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE"))
    env = Variable.get('env')
    s = snowflake_audit()
    # Creating a Snowflake connection and opening a cursor
    try:
        cursor = SnowflakeCursor(snf_params)
        logging.info("connected to snowflake")
        s.start_audit(cursor, 'PROPERTY_TENANT_CAM_HISTORY', snf_params['schema'], dag.dag_id, 'load_data')
        sp_call_query = "CALL {database}.{schema}.SP_LOAD_PROPERTY_TENANT_CAM_HISTORY('{SOURCE_SCHEMA}')".format(
            database=env.upper() + '_TZ',
            schema='EDW',
            SOURCE_SCHEMA=Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")
        )

        cursor.execute(sp_call_query)
        cursor.close()
        logging.info('Load Queries Completed Successfully!')

    except Exception as e:
        logging.error(f"Error encountered in loading data: {e}")
        raise e


def create_property_tenant_history_files(**kwargs):
    env = Variable.get("env")
    try:
        # Glue Job Operator
        run_glue_job = GlueJobOperator(
            task_id='property_tenant_history_files',
            job_name=f'edw-property-tenant-history-files-{env}-invh',
            script_args={'--DAG_ID': kwargs['dag'].dag_id,
                         '--TASK_ID': 'property_tenant_history_files',
                         '--CHUNK_SIZE': Variable.get('edw_property_tenant_history_files_chunksno')},
            region_name='us-east-1'
        )

        run_glue_job.execute(context=kwargs)
    except Exception as e:
        # Log the error with details
        logging.error(f"An error occurred during the Glue job execution: {str(e)}")
        raise e

    logging.info("All Property Tenant History files created successfully")


# # Function to decide whether to upload file from SharePoint to S3 based on the 'flag' variable
# def conditional_upload_file_from_sharepoint_to_s3():
#     flag = Variable.get('sharepoint_ingestion_flag_propertytenanthistory')  # default_var='no'
#     if flag.lower() == 'yes':
#         upload_to_sharepoint()
#     else:
#         logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


# def upload_to_sharepoint():
#     s3_bucket = Variable.get("edw_s3_bucket")
#     s3_client = boto3.client('s3', region_name='us-east-1')
#     filename_key = 'edw-adhoc-loads/' + \
#         'Create_PropertyTenantHistory_CSV_Files_From_Yardi_For_IMG/' + \
#         'PropertyTenantHistory/PropertyTenantHistory.csv'
#     allcode_filename_key = 'edw-adhoc-loads/' + \
#         'Create_PropertyTenantHistory_CSV_Files_From_Yardi_For_IMG/' + \
#         'PropertyTenantHistory_AllCode/PropertyTenantHistory_AllCode.csv'
#     filelist = [filename_key, allcode_filename_key]

#     for filenamekey in filelist:
#         env = Variable.get("env")

#         # Set SharePoint details
#         site_id = 'd6567a36-7081-4850-b012-5f662615041c'
#         drive_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJlMye2F5nF4Q78lZus2tugd'
#         # Specify the file name as it should appear in SharePoint
#         file_name = filenamekey.split('/')[-1]
#         logging.info(file_name)
#         logging.info(filenamekey)

#         # Download file from S3
#         try:
#             response = s3_client.get_object(Bucket=s3_bucket, Key=filenamekey)
#             file_content = response['Body'].read()

#             # Authenticate and get an access token
#             client_id = _get_ssm_value('/edw/users/sharepoint/client_id')
#             client_secret = _get_ssm_value('/edw/users/sharepoint/client_secret')
#             tenant_id = _get_ssm_value('/edw/users/sharepoint/tenant_id')

#             if env == 'prod':
#                 library_name = 'Live'
#             elif env == 'qa':
#                 library_name = 'QA'
#             else:
#                 library_name = 'Dev'

#             auth_url = f'https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token'
#             data = {
#                 'grant_type': 'client_credentials',
#                 'client_id': client_id,
#                 'client_secret': client_secret,
#                 'scope': 'https://graph.microsoft.com/.default'
#             }
#             response = requests.post(auth_url, data=data)
#             access_token = response.json()['access_token']

#             # Upload file to SharePoint
#             upload_url = f'https://graph.microsoft.com/v1.0/sites/{site_id}/drives/{drive_id}/root:/{library_name}/{file_name}:/content'
#             headers = {
#                 'Authorization': f'Bearer {access_token}',
#                 'Content-Type': 'text/plain'  # Adjust content type as needed
#             }
#             logging.info(upload_url)

#             response = requests.put(upload_url, headers=headers, data=file_content)
#             logging.info(response.status_code)
#             if response.status_code == 201:
#                 logging.info(f"File {file_name} uploaded successfully to SharePoint.")
#             else:
#                 logging.error(f"Error uploading file {file_name} to SharePoint: {response.text}")

#         except Exception as e:
#             logging.error(f"Error: {str(e)}")


# def delete_file():
#     s3_bucket = Variable.get("edw_s3_bucket")
#     s3_client = boto3.client('s3', region_name='us-east-1')
#     key = 'edw-adhoc-loads/' + \
#         'Create_PropertyTenantHistory_CSV_Files_From_Yardi_For_IMG/' + \
#         'PropertyTenantHistory/PropertyTenantHistory.csv'
#     allcodekey = 'edw-adhoc-loads/' + \
#         'Create_PropertyTenantHistory_CSV_Files_From_Yardi_For_IMG/' + \
#         'PropertyTenantHistory_AllCode/PropertyTenantHistory_AllCode.csv'
#     # deleting original files
#     s3_client.delete_object(Bucket=s3_bucket, Key=key)
#     logging.info('PropertyTenantHistory.csv Deleted')
#     s3_client.delete_object(Bucket=s3_bucket, Key=allcodekey)
#     logging.info('PropertyTenantHistory_AllCode.csv Deleted')


# def convert_csv_to_excel(**kwargs):
#     s3_bucket = Variable.get("edw_s3_bucket")
#     env = Variable.get("env")
#     convert_csv_to_excel_job_name = f'propertytenanthistory-csv-to-excel-{env}-invh'
#     convert_csv_to_excel_job_var = GlueJobOperator(
#         task_id='convert_csv_to_excel_job_var',
#         job_name=convert_csv_to_excel_job_name,
#         script_args={
#             "--TASK_ID": convert_csv_to_excel_job_name,
#             "--DAG_ID": dag.dag_id,
#             "--s3_bucket": s3_bucket
#         },
#         dag=dag
#     )
#     convert_csv_to_excel_job_var.execute(kwargs)


start_extract = DummyOperator(task_id='start_extract', dag=dag)

# conditional_upload_file_from_sharepoint_to_s3 = PythonOperator(
#     task_id='conditional_upload_file_from_sharepoint_to_s3',
#     python_callable=conditional_upload_file_from_sharepoint_to_s3,
#     provide_context=True,
#     dag=dag
# )

# delete_file = PythonOperator(
#     task_id='delete_file',
#     python_callable=delete_file,
#     provide_context=True,
#     dag=dag
# )

# convert_csv_to_excel = PythonOperator(
#     task_id='convert_csv_to_excel',
#     python_callable=convert_csv_to_excel,
#     provide_context=True,
#     dag=dag
# )

load_property_tenant_cam_history = PythonOperator(
    task_id='load_property_tenant_cam_history',
    python_callable=load_property_tenant_cam_history,
    provide_context=True,
    dag=dag
)

create_property_tenant_history_files = PythonOperator(
    task_id='create_property_tenant_history_files',
    python_callable=create_property_tenant_history_files,
    provide_context=True,
    dag=dag,
)

archive_property_tenant_files = PythonOperator(
    task_id="archive_property_tenant_files",
    python_callable=archive_property_tenant_files,
    provide_context=True,
    dag=dag,
)

end_extraction = DummyOperator(task_id='end_extraction', dag=dag)

start_extract \
    >> load_property_tenant_cam_history \
    >> archive_property_tenant_files \
    >> create_property_tenant_history_files \
    >> end_extraction
