import logging
import paramiko
import traceback
import boto3
import requests
from airflow import DAG
from airflow.operators.python_operator import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
import pendulum
from datetime import datetime, timedelta
import datetime as dt
import pandas as pd
from io import BytesIO
from airflow.models import Variable
import zipfile
from custom.common.snowflake_audit import snowflake_audit
import json


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 1, 25, tz="America/Chicago"),
    'provide_context': True,
    'retries': 3
}

# This dag uses 2 airflow variables     s3_bucket = Variable.get('edw_s3_bucket') ;  edw_corelogic = Variable.get('edw_corelogic')
# and 2 primarily focussed EDW SSM's (sftp_username = _get_ssm_value('/edw/users/sftplanding/username') ; sftp_password = _get_ssm_value('/edw/users/sftplanding/password') )
dag = DAG(
    'edw-adhoc-corelogic-hpa-index-files',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='0 7 * * *',
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


# get the bolot3 client object
def _get_boto_client(service_name):
    try:
        return boto3.client(service_name, region_name='us-east-1')
    except Exception as e:
        logging.error(f"Error in getting boto3 client: {e}")
        return None


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    try:
        client = _get_boto_client('ssm')
        resource = client.get_parameter(Name=name, WithDecryption=True)
        return resource['Parameter']['Value']
    except Exception as e:
        logging.error(f"Error in getting SSM value: {e}")
        return None


# will get the most recent main folder in the S3 bucket inside the CoreLogic folder.
def get_recent_folder(s3_client, s3_bucket, zip_folder_path):
    folder_list = []
    response = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=zip_folder_path, Delimiter='/')

    for content in response.get('CommonPrefixes', []):
        folder_list.append(list(content.values())[0])

    if len(folder_list) > 0:
        recent_folder = max(list(map(lambda x: int(x.split('/')[-2]), folder_list)))
        recent_folder_datetime = dt.datetime.strptime(str(recent_folder), '%Y%m%d').date()
    else:
        recent_folder_datetime = dt.date(1900, 1, 1)

    logging.info(f"Recent folder in S3 is: {recent_folder_datetime}")
    return recent_folder_datetime


def delete_all_objects_from_s3_folder(s3_client, s3_bucket, unzip_folder_path):
    try:
        response = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=unzip_folder_path)
        logging.info(f"Searching for files to be deleted in this folder: {unzip_folder_path}")
        files_in_folder = response.get("Contents", [])

        if not files_in_folder:
            logging.info("No objects found in the folder to delete.")
            return

        files_to_delete = [{"Key": obj["Key"]} for obj in files_in_folder]

        # Delete all files in the folder
        delete_response = s3_client.delete_objects(
            Bucket=s3_bucket, Delete={"Objects": files_to_delete}
        )

        logging.info(f"The file which is going to be deleted is {delete_response}")
    except Exception as e:
        logging.error(f"An error occurred: {str(e)}")


def create_download_file():
    s3_client = _get_boto_client('s3')
    s3_bucket = Variable.get('edw_s3_bucket')
    edw_corelogic = Variable.get('edw_corelogic')
    current_date = datetime.today().strftime("%Y%m%d")
    file_key = edw_corelogic + "zip/" + current_date + "/SuccessFull_File_Download.txt"
    file_content = b"The files of the current month have been downloaded successfully!"
    s3_client.put_object(Bucket=s3_bucket, Key=file_key, Body=file_content)


def handle_error(**kwargs):
    env = Variable.get("env")
    execution_date = kwargs['execution_date'].strftime('%Y-%m-%d')
    exception = kwargs.get('exception')
    ti = kwargs['task_instance']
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
            f"edw-adhoc-loads/corelogic/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


# this function will download files from the specified SFTP to a location in the specified S# bucket
def download_files(**kwargs):
    logging.info("download_files has started")
    env = Variable.get("env")
    edw_corelogic = Variable.get('edw_corelogic')
    zip_folder_path = edw_corelogic + "zip/"
    # folder for this month's file downloads
    new_foldername = str(datetime.today().strftime("%Y%m%d"))
    foldername = kwargs['foldername']
    target_foldername = zip_folder_path + new_foldername + '/' + foldername + '/'

    sftp_to_s3_ingestion_glue_job_var = GlueJobOperator(
        task_id='edw-corelogic_sftp_to_s3_download',
        job_name=f'edw-corelogic-sftp-to-s3-download-{env}-invh',
        script_args={
            "--TASK_ID": 'edw_corelogic_sftp_to_s3_download',
            "--DAG_ID": dag.dag_id,
            "--bucket_prefix": 'datalake-data-and-analytics',
            "--file_prefix": ' ',
            "--get_latest_file": '0',
            "--s3_folder": target_foldername,
            "--sftp_folder": foldername,
            "--sftp_host": '/edw/users/sftplanding/host',
            "--sftp_password": '/edw/users/sftplanding/password',
            "--sftp_root_dir": '/users/Prerana Sharma/',
            "--sftp_username": '/edw/users/sftplanding/username',
            "--file_suffix": '.zip'
        },
        dag=dag, on_failure_callback=handle_error
    )
    sftp_to_s3_ingestion_glue_job_var.execute(kwargs)


# this will unzip the files which are present on a folder in S3 bucket and load the unzip files on another folder in the S3 bucket
def unzip_files(s3_resource, s3_bucket, zip_folder_path, unzip_folder_path):
    logging.info("This function has started: unzip_files")
    s3_client = _get_boto_client('s3')
    zipped_keys = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=zip_folder_path, Delimiter="/")
    logging.info(f"Zipped folder path:{zip_folder_path}")
    file_list = []
    for key in zipped_keys['Contents']:
        if '.zip' in key['Key']:
            if '/reas_csi/CSI_Bulk_Export_by_CBSA_' in key['Key'] or '/reas_csi/CSI_Bulk_Export_by_STATE_' in key['Key'] or '/CSI_Forecast_by_CBSA_' in key['Key']:
                file_list.append(key['Key'])

    # Now create zip object one by one, this below is for 1st file in file_list
    for zipFile in file_list:
        obj = s3_client.get_object(Bucket=s3_bucket, Key=zipFile)
        z = zipfile.ZipFile(BytesIO(obj['Body'].read()))

        for filename in z.namelist():
            s3_resource.meta.client.upload_fileobj(
                z.open(filename),
                Bucket=s3_bucket,
                Key=unzip_folder_path + f'{filename}')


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


# this function will filter and manipulate the CSV files and create new files and save them on a folder.
def manipulate_csv():
    logging.info("This function has started:manipulate_csv")
    s3_client = _get_boto_client('s3')
    s3_resource = boto3.resource('s3')
    s3_bucket = Variable.get('edw_s3_bucket')
    edw_corelogic = Variable.get('edw_corelogic')
    unzip_folder_path = edw_corelogic + "unzip/"
    csv_folder_path = edw_corelogic + "csv/"
    unzipped_keys = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=unzip_folder_path, Delimiter="/")
    logging.info(f"Unzipped folder path: {unzip_folder_path}")
    state_name_filter = 'United States'
    tier_code_filter = 13
    cbsa_name_filters = ["Atlanta-Sandy Springs-Roswell GA Metropolitan Statistical Area",
                         "Charlotte-Concord-Gastonia NC-SC Metropolitan Statistical Area",
                         "Chicago-Naperville-Elgin IL-IN-WI Metropolitan Statistical Area",
                         "Dallas-Fort Worth-Arlington TX Metropolitan Statistical Area",
                         "Denver-Aurora-Lakewood CO Metropolitan Statistical Area",
                         "Houston-The Woodlands-Sugar Land TX Metropolitan Statistical Area",
                         "Jacksonville FL Metropolitan Statistical Area",
                         "Las Vegas-Henderson-Paradise NV Metropolitan Statistical Area",
                         "Los Angeles-Long Beach-Anaheim CA Metropolitan Statistical Area",
                         "Miami-Fort Lauderdale-West Palm Beach FL Metropolitan Statistical Area",
                         "Minneapolis-St. Paul-Bloomington MN-WI Metropolitan Statistical Area",
                         "Nashville-Davidson--Murfreesboro--Franklin TN Metropolitan Statistical Area",
                         "Orlando-Kissimmee-Sanford FL Metropolitan Statistical Area",
                         "Phoenix-Mesa-Scottsdale AZ Metropolitan Statistical Area",
                         "Riverside-San Bernardino-Ontario CA Metropolitan Statistical Area",
                         "Sacramento--Roseville--Arden-Arcade CA Metropolitan Statistical Area",
                         "San Diego-Carlsbad CA Metropolitan Statistical Area",
                         "Seattle-Tacoma-Bellevue WA Metropolitan Statistical Area",
                         "Tampa-St. Petersburg-Clearwater FL Metropolitan Statistical Area",
                         "San Antonio-New Braunfels TX Metropolitan Statistical Area",
                         "Indianapolis-Carmel-Anderson IN Metropolitan Statistical Area",
                         "Austin-Round Rock TX Metropolitan Statistical Area",
                         "Memphis TN-MS-AR Metropolitan Statistical Area"
                         ]
    file_list = []

    for key in unzipped_keys['Contents']:
        file_list.append(key['Key'])

    file_list = list(filter(lambda x: '.CSV' in x, file_list))
    # Now create zip object one by one, this below is for 1st file in file_list
    sf_secret = get_snowflake_info()
    snf_params = {
        'snowflake_user': sf_secret['snf_user'],
        'account': sf_secret['snf_account'],
        'warehouse': sf_secret['snf_warehouse'],
        'database': sf_secret['snf_database'],
        'schema': sf_secret['snf_schema'],
        'snowflake_role': sf_secret['snf_role']
    }

    cur = SnowflakeCursor(snf_params)
    s = snowflake_audit()
    s.start_audit(cur, 'CORELOGIC', 'EDW_STAGING', dag.dag_id, 'download_files')

    for zipFiles in file_list:
        obj = s3_client.get_object(Bucket=s3_bucket, Key=zipFiles)
        filename = zipFiles[zipFiles.rindex('/')+1:]
        if 'CSI_Bulk_Export_by_CBSA_' in filename or 'CSI_Forecast_by_CBSA_' in filename:
            dframe = pd.read_csv(BytesIO(obj['Body'].read()))
            filtereddf = dframe.loc[dframe['TIER_CODE'] == tier_code_filter]
            filtereddf = filtereddf.loc[filtereddf['CBSA_NAME'].isin(cbsa_name_filters)]
            csv_buffer = BytesIO()
            filtereddf.to_csv(csv_buffer, index=False)
            s3_resource.Object(s3_bucket, csv_folder_path + 'IH_' + filename).put(Body=csv_buffer.getvalue())
        elif 'CSI_Bulk_Export_by_STATE_' in filename:
            dframe = pd.read_csv(BytesIO(obj['Body'].read()))
            filtereddf = dframe.loc[dframe['TIER_CODE'] == tier_code_filter]
            filtereddf = filtereddf.loc[filtereddf['STATE_NAME'] == state_name_filter]
            csv_buffer = BytesIO()
            filtereddf.to_csv(csv_buffer, index=False)
            s3_resource.Object(s3_bucket, csv_folder_path + 'IH_' + filename).put(Body=csv_buffer.getvalue())


def conditional_upload_file_from_sharepoint_to_s3():
    flag = Variable.get('sharepoint_ingestion_flag_corelogichpa')  # default_var='no'
    if flag.lower() == 'yes':
        upload_to_sharepoint()
    else:
        logging.info("Skipping upload_file_from_sharepoint_to_s3 task as flag is set to 'no'")


def upload_to_sharepoint():
    # Initialize S3 client
    s3_resource = boto3.resource('s3')
    s3_client = _get_boto_client('s3')
    s3_bucket = Variable.get('edw_s3_bucket')
    edw_corelogic = Variable.get('edw_corelogic')
    csv_folder_path = edw_corelogic + "csv/"
    ihfilter_folder_path = edw_corelogic + "ihfilter/"
    csv_keys = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=csv_folder_path, Delimiter="/")
    for key in csv_keys['Contents']:
        if '.CSV' in key['Key']:
            target_key = str(key['Key']).replace(csv_folder_path, ihfilter_folder_path)
            logging.info(f"Target key for the copy is:{target_key}")
            copy_source = {'Bucket': s3_bucket, 'Key': key['Key']}
            logging.info(f"Source key for the copy is:{copy_source}")
            s3_resource.meta.client.copy_object(
                Bucket=s3_bucket,
                CopySource=copy_source,
                Key=target_key
            )

            # Code to upload on SharePoint
            env = Variable.get("env")

            # Set SharePoint details
            site_id = 'd6567a36-7081-4850-b012-5f662615041c'
            drive_id = 'b!SPEgu4zxpUqZZKZyOaN1rAKHd3nPXJZCneAn0c3mvJnBITdaC0guS69xefXRtLaK'
            file_name = target_key.split(ihfilter_folder_path)[-1]  # Specify the file name as it should appear in SharePoint
            logging.info(file_name)

            # Download file from S3
            try:
                response = s3_client.get_object(Bucket=s3_bucket, Key=target_key)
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


# function to connect to SFTP
def connect_to_sftp(hostname, username, password):
    try:
        transport = paramiko.Transport((hostname, 22))
        transport.connect(username=username, password=password)
        return paramiko.SFTPClient.from_transport(transport)
    except Exception as e:
        logging.error(f"Error in connecting to SFTP: {e}")
        return None


def load_reas_csi_forecasts_metadata():
    reas_csi_forecasts_foldername = 'reas_csi_forecasts'
    logging.info("load_reas_csi_forecasts_metadata has initiated")
    sftp_username = _get_ssm_value("/edw/users/sftplanding/username")
    sftp_password = _get_ssm_value("/edw/users/sftplanding/password")
    host = _get_ssm_value("/edw/users/sftplanding/host")
    rootdir = '/users/Prerana Sharma/'

    # Create an SFTP client
    with connect_to_sftp(host, sftp_username, sftp_password) as sftp:

        # change to a subdirectory if required
        sftp.chdir(rootdir + '/' + reas_csi_forecasts_foldername)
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
        cur = SnowflakeCursor(snf_params)

        for i in sftp.listdir_attr(""):
            if i.filename.split('.')[-1].lower() == 'zip':
                sql_command = ("INSERT INTO {database}.EDW_STAGING.CoreLogicFilesMetadata (RootFolderName, FileName, ChangedDateTime, FileSize) VALUES \
                ('" + reas_csi_forecasts_foldername + "','" + str(i.filename) + "','" + str(pd.to_datetime(int(i.st_mtime), unit='s') + timedelta(hours=5.5)) + "'," + str(i.st_size) + ")").format(database=snf_database)
                logging.info(sql_command)
                cur.execute(sql_command)

        sql_command = "Select MAX(CAST(ChangedDateTime AS DATE)) as MaxChangedDateTime From {database}.EDW_STAGING.CoreLogicFilesMetadata \
                                    Where RootFolderName='{0}'".format(reas_csi_forecasts_foldername, database=snf_database)
        cur.execute(sql_command)
        reas_csi_forecasts_max_changed_datetime = cur.fetchone()
        logging.info(f"reas_csi_forecasts_max_changed_datetime is :{reas_csi_forecasts_max_changed_datetime}")
        logging.info("load_reas_csi_forecasts_metadata has ended")
        cur.close()
        return reas_csi_forecasts_max_changed_datetime


def check_process_flag():
    s3_client = _get_boto_client('s3')
    s3_bucket = Variable.get('edw_s3_bucket')
    edw_corelogic = Variable.get('edw_corelogic')
    zip_folder_path = edw_corelogic + "zip/"
    recent_folder = get_recent_folder(s3_client, s3_bucket, zip_folder_path).strftime('%Y%m%d')
    logging.info(recent_folder)
    latest_folder_path = zip_folder_path + recent_folder + "/"
    logging.info(latest_folder_path)
    response = s3_client.list_objects_v2(Bucket=s3_bucket, Prefix=latest_folder_path, Delimiter='/')
    filelist = response.get('Contents', [])
    logging.info(filelist)
    logging.info(response)
    recent_s3_folder_month = int(str(recent_folder)[4:6])
    max_reas_csi_forecast_folder = load_reas_csi_forecasts_metadata()[0].strftime('%Y%m%d')
    reas_csi_forecast_folder_month = int(str(max_reas_csi_forecast_folder)[4:6])
    logging.info(recent_s3_folder_month)
    logging.info(reas_csi_forecast_folder_month)
    logging.info(len(filelist))
    exists = any(obj['Key'].endswith('SuccessFull_File_Download.txt') for obj in filelist)
    if len(filelist) > 0 and exists:
        logging.info("The Entire Folder was downloaded properly!")
    elif recent_s3_folder_month >= reas_csi_forecast_folder_month:
        delete_all_objects_from_s3_folder(s3_client, s3_bucket, latest_folder_path)
    recent_folder = get_recent_folder(s3_client, s3_bucket, zip_folder_path).strftime('%Y%m%d')
    logging.info(max_reas_csi_forecast_folder)
    logging.info(recent_folder)
    if int(recent_folder) < int(max_reas_csi_forecast_folder):
        return ['download_reas_csi_files', 'download_reas_csi_forecast_files']


def clean_s3_unzip_files():
    s3_client = _get_boto_client('s3')
    s3_resource = boto3.resource('s3')
    s3_bucket = Variable.get('edw_s3_bucket')
    edw_corelogic = Variable.get('edw_corelogic')
    zip_folder_path = edw_corelogic + "zip/"
    unzip_folder_path = edw_corelogic + "unzip/"
    csv_folder_path = edw_corelogic + "csv/"
    ihfilter_folder_path = edw_corelogic + "ihfilter/"
    reas_csi_foldername = 'reas_csi'
    reas_csi_forecasts_foldername = 'reas_csi_forecasts'
    new_foldername = str(datetime.today().strftime("%Y%m%d"))
    s3_reas_csi_folder_path = zip_folder_path + new_foldername + '/' + reas_csi_foldername + '/'
    s3_reas_csi_forecasts_folder_path = zip_folder_path + new_foldername + '/' + reas_csi_forecasts_foldername + '/'

    logging.info('Cleaning Target Folders')
    delete_all_objects_from_s3_folder(s3_client, s3_bucket, unzip_folder_path)
    delete_all_objects_from_s3_folder(s3_client, s3_bucket, csv_folder_path)
    delete_all_objects_from_s3_folder(s3_client, s3_bucket, ihfilter_folder_path)
    logging.info('unzipping the selected files')
    unzip_files(s3_resource, s3_bucket, s3_reas_csi_folder_path, unzip_folder_path)
    unzip_files(s3_resource, s3_bucket, s3_reas_csi_forecasts_folder_path, unzip_folder_path)


# Airflow Orchestration Code Starts from Here
start_download = DummyOperator(
    task_id='start_download',
    dag=dag
)

task_check_process_flag = BranchPythonOperator(
    task_id='check_process_flag',
    python_callable=check_process_flag,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error
)

download_reas_csi_files = PythonOperator(
    task_id="download_reas_csi_files",
    python_callable=download_files,
    provide_context=True,
    op_kwargs={"foldername": 'reas_csi'},
    dag=dag,
    on_failure_callback=handle_error
)

download_reas_csi_forecast_files = PythonOperator(
    task_id="download_reas_csi_forecast_files",
    python_callable=download_files,
    provide_context=True,
    op_kwargs={"foldername": 'reas_csi_forecasts'},
    dag=dag,
    on_failure_callback=handle_error
)

task_create_download_file = PythonOperator(
    task_id="create_download_file",
    python_callable=create_download_file,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error
)

clean_s3_unzip_files = PythonOperator(
    task_id="clean_s3_unzip_files",
    python_callable=clean_s3_unzip_files,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error
)

manipulate_csv = PythonOperator(
    task_id="manipulate_csv",
    python_callable=manipulate_csv,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error
)

conditional_upload_files_task = PythonOperator(
    task_id='conditional_upload_file_from_sharepoint_to_s3',
    python_callable=conditional_upload_file_from_sharepoint_to_s3,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error
)

end_download = DummyOperator(
    task_id='end_download',
    dag=dag
)

start_download >> task_check_process_flag >> [download_reas_csi_files, download_reas_csi_forecast_files] >> task_create_download_file >> clean_s3_unzip_files >> manipulate_csv >> conditional_upload_files_task >> end_download
