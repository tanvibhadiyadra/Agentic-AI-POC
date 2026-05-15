from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.python_operator import BranchPythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from datetime import date, timedelta, datetime
from custom.common.batch import new_batch
import traceback
import json
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.configuration import conf
import pytz
import paramiko
import os
import stat
from airflow.sensors.python import PythonSensor
from custom.common.aws_utility import aws_utility
import pendulum
from airflow.utils.trigger_rule import TriggerRule
import re

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    # 'start_date': datetime(2024, 1, 3),
    'start_date': pendulum.datetime(2024, 1, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

today = datetime.now().date()
month = today.strftime("%B")
year = today.year

datasets = ['credit_summary', 'utility_activations']
email_recipients = Variable.get("conservice_email_recipient", deserialize_json=True)
processed_file_email_recipients = Variable.get("conservice_processed_file_email_recipient", deserialize_json=True)
Variable.set("Conservice_Last_Ran_Dag_Name", "conservice-credit-summary-workflow")

dag = DAG(
    'conservice-credit-summary-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 8 * * 3',  # Weekly on Wednesday at 8 AM CST
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert,
    params={
        'conservice': '''{
            "load_type": "Incremental"
        }'''}  # Load Type can be Full Load also
)


start = DummyOperator(task_id='Begin', dag=dag)

end = DummyOperator(task_id='Stop', dag=dag, trigger_rule=TriggerRule.NONE_FAILED)


def get_snowflake_info():
    logging.info('Getting env info')
    ssm_client = aws_utility.create_client('ssm')

    env_value = Variable.get("env")
    snowflake_ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    sftp_ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/conservice/')

    snf_acc_value = snowflake_ssm_params.get('/users/snowflake/account')
    snf_user_value = snowflake_ssm_params.get('/users/snowflake/account/user')

    sftp_host_value = sftp_ssm_params.get('/conservice/sftp_host')
    sftp_username_value = sftp_ssm_params.get('/conservice/sftp_username')
    sftp_password_value = sftp_ssm_params.get('/conservice/sftp_password')

    env_var = {'env': env_value,
               'snf_account': snf_acc_value,
               'snf_user': snf_user_value,
               'sftp_host': sftp_host_value,
               'sftp_user': sftp_username_value,
               'sftp_password': sftp_password_value,
               'role': f"svc_{env_value}_etl_role"}
    # env_var['warehouse'] = 'AWS_WH'
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'conservice'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


def initialize_aws_resources():
    # secret = get_snowflake_info()
    env = Variable.get("env")
    sts_client = boto3.client('sts')
    # Get information about the AWS account
    account_info = sts_client.get_caller_identity()
    # Extract the account ID
    account_id = account_info['Account']

    sftp_to_s3_ingestion_glue_job_name = f'excel-sftp-to-s3-ingestion-{env}-invh'
    excel_to_csv_conversion_glue_job_name = f'excel-to-csv-conversion-{env}-invh'
    sftp_to_s3_config_file_path = f'datalake-jobs-code-{env}-us-east-1-{account_id}-invh/dna-datalake-glue/conservice/conservice_config.json'
    bucket, file_key = sftp_to_s3_config_file_path.split("/", 1)
    s3_client = boto3.client('s3')
    response = s3_client.get_object(Bucket=bucket, Key=file_key)
    config = json.loads(response['Body'].read().decode('utf-8'))

    excel_to_csv_config_file_path = f'datalake-jobs-code-{env}-us-east-1-{account_id}-invh/dna-datalake-glue/conservice/conservice_csv_config.json'

    aws_resources_values = {
        'env': env,
        'sftp_to_s3_ingestion_glue_job_name': sftp_to_s3_ingestion_glue_job_name,
        'excel_to_csv_conversion_glue_job_name': excel_to_csv_conversion_glue_job_name,
        'sftp_to_s3_config_file_path': sftp_to_s3_config_file_path,
        'config': config,
        'excel_to_csv_config_file_path': excel_to_csv_config_file_path
    }
    return aws_resources_values


def handle_error(context):
    aws_resources = initialize_aws_resources()
    env = aws_resources['env']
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
            f"conservice/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def get_latest_file_dates(dataset):
    try:
        sf_secret = get_snowflake_info()
        sftp_host = sf_secret['sftp_host']
        sftp_username = sf_secret['sftp_user']
        sftp_password = sf_secret['sftp_password']
        logging.info("All required SSM parameters are fetched")

        aws_resources = initialize_aws_resources()
        config = aws_resources['config']

        # Establish an SSH connection
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(sftp_host, username=sftp_username, password=sftp_password)
        # Create an SFTP client
        sftp = ssh.open_sftp()

        ftp_configs = config[dataset]
        remote_file_path = ftp_configs[0]["remote_file_path"]
        directory_path = os.path.dirname(remote_file_path)
        processed_path = os.path.join(directory_path, "Processed Files")
        file_list = sftp.listdir(path=directory_path)
        processed_files = sftp.listdir(path=processed_path)
        date_list = [m.group(0) for f in file_list
                     if (m := re.search(r'\d{1,2}\.\d{1,2}\.\d{2}', f)) and not stat.S_ISDIR(sftp.stat(f'{directory_path}/{f}').st_mode) and f.replace("..", ".") not in processed_files]
        return date_list

    except Exception as e:
        logging.error(f"An error occurred: {str(e)}")
        raise e


def move_file_to_processed_folder(dataset):
    try:
        sf_secret = get_snowflake_info()
        sftp_host = sf_secret['sftp_host']
        sftp_username = sf_secret['sftp_user']
        sftp_password = sf_secret['sftp_password']
        logging.info("All required SSM parameters are fetched")

        # Establish an SSH connection
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(sftp_host, username=sftp_username, password=sftp_password)
        # Create an SFTP client
        sftp = ssh.open_sftp()

        aws_resources = initialize_aws_resources()
        config = aws_resources['config']
        ftp_configs = config[dataset]
        remote_file_path = ftp_configs[0]["remote_file_path"]
        directory_path = os.path.dirname(remote_file_path)
        processed_path = os.path.join(directory_path, "Processed Files")
        processed_files = sftp.listdir(path=processed_path)
        file_list = [file for file in sftp.listdir(path=directory_path) if not stat.S_ISDIR(sftp.stat(f'{directory_path}/{file}').st_mode) and file.replace("..", ".") not in processed_files]

        for file in file_list:
            old_path = f'{directory_path}/{file}'
            new_path = f'{directory_path}/Processed Files/{file}'
            sftp.rename(old_path, new_path)
            logging.info(f"File {file} successfully moved from {old_path} to processed path {new_path}")

        sftp.close()
        ssh.close()
    except (paramiko.AuthenticationException, paramiko.SSHException) as e:
        logging.error(f"SFTP connection error: {str(e)}")
        raise e
    except Exception as e:
        logging.error(f"An error occurred: {str(e)}")
        raise e


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def send_email(dataset, **kwargs):
    execution_date = kwargs['execution_date']
    start_date = kwargs['dag'].default_args['start_date']
    delta = execution_date - start_date
    weeks_passed = delta.days // 7
    if weeks_passed % 2 == 0:
        email_details = kwargs['task_instance'].xcom_pull(key=f'email_details_{dataset}')
        obj = get_smtp_obj()
        ALERT_TO = []
        auxiliaryList = email_details.get('recipients')
        for key in auxiliaryList.keys():
            ALERT_TO.append(auxiliaryList[key])

        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

        msg = MIMEMultipart()
        msg['Subject'] = email_details.get('subject')
        msg['From'] = smtp_from
        mime_body = MIMEText(email_details.get('body'), 'plain')
        msg.attach(mime_body)

        obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
        obj.quit()


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, 'Conservice Credit Summary Dataset')
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch('Conservice Credit Summary Dataset', start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    batch_info = kwargs['dag_run'].conf.get('conservice')
    if batch_info is None:
        load_type = 'Incremental'
    else:
        batch_info = json.loads(batch_info)
        load_type = batch_info.get('load_type')
    kwargs['ti'].xcom_push(key='Conservice Datasets', value=batch.get('batch_id'))
    kwargs['ti'].xcom_push(key='Load Type', value=load_type)


def copy_data_to_snowflake(dataset, **kwargs):
    task_instance = kwargs['task_instance']
    current_batch_id = task_instance.xcom_pull(key='Conservice Datasets')
    run_date = date.today().strftime('%Y-%m-%d')
    logging.info('Starting copy from S3 to snowflake')
    s = snowflake_audit()
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    snowflake_cur = SnowflakeCursor(params)
    # env = sf_secret['env']
    task_id = f'conservice_{dataset}_rz_data'

    s.start_audit(snowflake_cur, dataset,
                  sf_secret['schema'], dag.dag_id, task_id)
    if dataset == 'credit_summary':
        sql = f""" COPY INTO {sf_secret['database']}.{sf_secret['schema']}.CREDIT_SUMMARY
                FROM (SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,TO_DATE(SPLIT_PART(SPLIT_PART(METADATA$FILENAME, '/', -1),' ',1), 'MM.DD.YY') as FILE_DATE,'{current_batch_id}' AS BATCH_ID,current_Timestamp() as "ETL_INSERT_TIMESTAMP"
                FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_CONSERVICE_DATA/credit_summary/processed_files/run_date={run_date}/)
                FILE_FORMAT = (FORMAT_NAME = '{sf_secret['database']}.{sf_secret['schema']}.CONSERVICE_FILE_FORMAT');"""
        logging.info(sql)
    elif dataset == 'utility_activations':
        sql = f"""
                COPY INTO {sf_secret['database']}.{sf_secret['schema']}.UTILITY_ACTIVATIONS
                FROM (
                    SELECT
                        $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,
                        '{current_batch_id}' AS BATCH_ID,
                        CURRENT_TIMESTAMP() AS ETL_INSERTED_TIMESTAMP,
                        TO_DATE(SPLIT_PART(SPLIT_PART(SPLIT_PART(METADATA$FILENAME, '/', -1),' ',-1),'_',1),'MM.DD.YY') AS FILE_DATE
                    FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_CONSERVICE_DATA/utility_activations/processed_files/run_date={run_date}/
                )
                FILE_FORMAT = (FORMAT_NAME = '{sf_secret['database']}.{sf_secret['schema']}.CONSERVICE_FILE_FORMAT');
                """
        logging.info(sql)

    snowflake_cur.execute(sql)
    res = snowflake_cur.fetchall()
    s.end_success_audit(res)
    snowflake_cur.close()


def choose_branch(dataset, **kwargs):
    # condition = check_latest_file(kwargs)
    dates = get_latest_file_dates(dataset)
    if dates:
        return f'dummy_for_{dataset}'
    else:
        env = Variable.get("env")
        run_date = date.today().strftime('%Y-%m-%d')
        subject = f"Conservice latest file not found in SFTP for {dataset} for {env}"
        body = f"""\
Hi Team,

Conservice latest file was not found on date {run_date} for {dataset} dataset in the SFTP directory.

"""
        email_details = {
            'subject': subject,
            'body': body,
            'recipients': email_recipients
        }
        kwargs['ti'].xcom_push(key=f'email_details_{dataset}', value=email_details)
        return f'email_trigger_for_{dataset}'


def sftp_to_s3_ingestion_glue_job(file_date, dataset, **kwargs):
    aws_resources = initialize_aws_resources()
    sftp_to_s3_ingestion_glue_job_name = aws_resources['sftp_to_s3_ingestion_glue_job_name']
    sftp_to_s3_config_file_path = aws_resources['sftp_to_s3_config_file_path']
    sftp_to_s3_ingestion_glue_job_var = GlueJobOperator(
        task_id=f'sftp_to_s3_ingestion_glue_job_var_{file_date}',
        job_name=sftp_to_s3_ingestion_glue_job_name,
        script_args={
            "--TASK_ID": 'sftp_to_s3_ingestion_glue_job_task',
            "--DAG_ID": dag.dag_id,
            "--config_file_path": sftp_to_s3_config_file_path,
            "--Source": dataset,
            "--Month": month,
            "--Year": str(year),
            "--file_date": file_date
        },
        dag=dag, on_failure_callback=handle_error
    )
    sftp_to_s3_ingestion_glue_job_var.execute(kwargs)


def excel_to_csv_conversion_glue_job(file_date, dataset, **kwargs):
    aws_resources = initialize_aws_resources()
    excel_to_csv_conversion_glue_job_name = aws_resources['excel_to_csv_conversion_glue_job_name']
    excel_to_csv_config_file_path = aws_resources['excel_to_csv_config_file_path']
    excel_to_csv_conversion_glue_job_var = GlueJobOperator(
        task_id=f'excel_to_csv_conversion_glue_job_var_{file_date}',
        job_name=excel_to_csv_conversion_glue_job_name,
        script_args={
            "--TASK_ID": 'excel_to_csv_conversion_glue_job_task',
            "--DAG_ID": dag.dag_id,
            "--config_file_path": excel_to_csv_config_file_path,
            "--Source": dataset,
            "--Month": month,
            "--Year": str(year),
            "--file_date": file_date,
            "--run_date": date.today().strftime('%Y-%m-%d')
        },
        dag=dag, on_failure_callback=handle_error
    )
    excel_to_csv_conversion_glue_job_var.execute(kwargs)


run_dbt_task = DBTOperator(
    task_id='conservice_dbt_job',
    job_name=f"conservice-job-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:conservicecreditdataset tag:utilityactivations --vars '{"conservice_batch_id": "{{ ti.xcom_pull(key="Conservice Datasets")}}"}' '''
    ],
    dag=dag,
    trigger_rule=TriggerRule.NONE_FAILED
)


def check_edw_status():
    try:
        env = Variable.get("env")
        query = f"SELECT COUNT(*) AS COUNT FROM {env}_TZ.EDW.SNF_EDW_LOAD_STATUS WHERE CAST(INSERTDATETIME AS DATE) = CURRENT_DATE() AND STATUS = 'COMPLETED'"
        sf_secret = get_snowflake_info()
        params = {'snowflake_user': sf_secret['snf_user'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': sf_secret['role']
                  }
        snowflake_cur = SnowflakeCursor(params)
        snowflake_cur.execute(query)
        response = snowflake_cur.fetch_single_element()
        logging.info(f"Returned Response is {response}")
        # logging.info(str(datetime.strptime(str(kwargs['execution_date']), '%Y-%m-%dT%H:%M:%S%z').strftime('%Y-%m-%d')))
        if response == 1:
            return True
        return False
    except Exception as e:
        logging.info(f"Error checking EDW Load Status: {str(e)}")
        return False


sensor_task = PythonSensor(
    task_id='sensor_task',
    python_callable=check_edw_status,
    poke_interval=300,
    soft_fail=True,
    timeout=3600,
    mode='poke',
    dag=dag,
)
start_conservice_batch = PythonOperator(
    task_id='start_conservice_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'conservice'},
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)

run_cz_conservice_dag = TriggerDagRunOperator(
    task_id="cz_conservice_dag",
    trigger_dag_id="cz_conservice",
    dag=dag,
)


def invoke_dataflow(dataset):
    branch_operator = BranchPythonOperator(
        task_id=f'branch_operator_for_{dataset}',
        python_callable=choose_branch,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    email_trigger = PythonOperator(
        task_id=f'email_trigger_for_{dataset}',
        python_callable=send_email,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    copy_command = PythonOperator(
        task_id=f"copy_data_to_snowflake_for_{dataset}",
        python_callable=copy_data_to_snowflake,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    move_file_to_remote_processed_folder_task = PythonOperator(
        task_id=f"move_file_to_remote_processed_folder_task_for_{dataset}",
        python_callable=move_file_to_processed_folder,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )
    dummy = DummyOperator(task_id=f'dummy_for_{dataset}', dag=dag)
    start >> sensor_task >> start_conservice_batch >> branch_operator
    branch_operator >> [email_trigger, dummy]
    email_trigger >> end
    dummy >> copy_command >> move_file_to_remote_processed_folder_task >> run_dbt_task >> run_cz_conservice_dag >> end

    for dt in get_latest_file_dates(dataset):
        sftp_to_s3_ingestion_glue_job_task = PythonOperator(
            task_id=f'sftp_to_s3_ingestion_glue_job_for_{dt}_for_{dataset}',
            python_callable=sftp_to_s3_ingestion_glue_job,
            provide_context=True,
            op_kwargs={'file_date': dt, 'dataset': dataset},
            dag=dag,
            on_failure_callback=handle_error
        )

        excel_to_csv_conversion_glue_job_task = PythonOperator(
            task_id=f'excel_to_csv_conversion_glue_job_for_{dt}_for_{dataset}',
            python_callable=excel_to_csv_conversion_glue_job,
            provide_context=True,
            op_kwargs={'file_date': dt, 'dataset': dataset},
            dag=dag,
            on_failure_callback=handle_error
        )
        sensor_task >> start_conservice_batch >> branch_operator >> dummy >> sftp_to_s3_ingestion_glue_job_task >> excel_to_csv_conversion_glue_job_task >> copy_command >> move_file_to_remote_processed_folder_task >> run_dbt_task >> run_cz_conservice_dag >> end
    return [branch_operator, email_trigger, copy_command, move_file_to_remote_processed_folder_task, start_conservice_batch, dummy]


tasks = [invoke_dataflow(args) for args in datasets]
tasks
# start >> get_dag_parameter_values >> branch_operator
# email_trigger >> end
# start_conservice_batch >> sftp_to_s3_ingestion_glue_job_task >> excel_to_csv_conversion_glue_job_task >> copy_command
# copy_command >> move_file_to_remote_processed_folder_task >> rcz_dbt_job_task >> utility_type_dbt_job_task >> tz_dbt_job_task >> end
# branch_operator >> [email_trigger, start_conservice_batch]
