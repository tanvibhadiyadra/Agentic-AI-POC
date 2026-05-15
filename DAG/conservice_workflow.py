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
from dateutil.relativedelta import relativedelta
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.configuration import conf
import pytz
import paramiko
import os
from airflow.sensors.python import PythonSensor
from custom.common.aws_utility import aws_utility
import pendulum
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    # 'start_date': datetime(2024, 1, 1),
    'start_date': pendulum.datetime(2024, 1, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

datasets = Variable.get("conservice_datasets", deserialize_json=True)
Variable.set("Conservice_Last_Ran_Dag_Name", "conservice-workflow")

current_date = datetime.now()
previous_month_date = current_date - relativedelta(months=1)
previous_month_name = previous_month_date.strftime("%B")
previous_month_year = previous_month_date.year

dag = DAG(
    'conservice-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 7 18 * *',  # Monthly on the 18th at 7 AM CST
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert,
    params={
        'conservice': f'''{{
            "id": "Conservice",
            "month": \"{previous_month_name}\",
            "year": \"{previous_month_year}\",
            "run_date": \"{date.today().strftime('%Y-%m-%d')}\",
            "load_type": "Incremental"
        }}'''}  # Load Type can be Full Load also
)


def get_parameter_values(batch_key, **kwargs):
    batch_info = kwargs['dag_run'].conf.get(batch_key)
    if batch_info is None:
        month = previous_month_name
        year = previous_month_year
        run_date = date.today().strftime('%Y-%m-%d')
    else:
        batch_info = json.loads(batch_info)
        month = batch_info.get('month')
        year = batch_info.get('year')
        run_date = batch_info.get('run_date')
    month_year = f"{month} {year}"
    month_date = datetime.strptime(month, '%B')
    month_number = month_date.month
    number_month_year = f"{month_number}.{year}"

    param_values = {'month': month,
                    'year': year,
                    'month_year': month_year,
                    'number_month_year': number_month_year,
                    'run_date': run_date}
    kwargs['ti'].xcom_push(key='Parameters', value=param_values)


start = DummyOperator(task_id='Begin', dag=dag)
end = DummyOperator(task_id='Stop', trigger_rule=TriggerRule.NONE_FAILED, dag=dag)

run_cz_conservice_dag = TriggerDagRunOperator(
    task_id="cz_conservice_dag",
    trigger_dag_id="cz_conservice",
    dag=dag,
)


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


def check_latest_file(dataset, kwargs):
    try:
        email_recipients = Variable.get("conservice_email_recipient", deserialize_json=True)
        processed_file_email_recipients = Variable.get("conservice_processed_file_email_recipient", deserialize_json=True)
        sf_secret = get_snowflake_info()
        sftp_host = sf_secret['sftp_host']
        sftp_username = sf_secret['sftp_user']
        sftp_password = sf_secret['sftp_password']
        logging.info("All required SSM parameters are fetched")

        aws_resources = initialize_aws_resources()
        config = aws_resources['config']
        env = aws_resources['env']

        parameters = kwargs['task_instance'].xcom_pull(key='Parameters')

        # Establish an SSH connection
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(sftp_host, username=sftp_username, password=sftp_password)
        # Create an SFTP client
        sftp = ssh.open_sftp()

        ftp_configs = config[dataset]
        for ftp_config in ftp_configs:
            remote_file_path = ftp_config["remote_file_path"]

            remote_file_path = remote_file_path.format(current_year=parameters.get('year'),
                                                       month_year=parameters.get('month_year'),
                                                       number_month_year=parameters.get('number_month_year'))
            file_name = os.path.basename(remote_file_path)
            directory_path = os.path.dirname(remote_file_path)
            processed_remote_path = f"{directory_path}/Processed Files"

            # try:
            if file_name in sftp.listdir(path=directory_path):
                logging.info(
                    f"Conservice latest file exists for month {parameters.get('month')} for {dataset} on SFTP server")
                kwargs['ti'].xcom_push(key=f'remote_file_path_{dataset}', value=remote_file_path)
                kwargs['ti'].xcom_push(key=f'processed_remote_path_{dataset}', value=processed_remote_path)
                return 1
            elif file_name in sftp.listdir(path=processed_remote_path):
                logging.info(f"Conservice file {file_name} is already processed for {dataset} dataset.")
                subject = f"The same file already processed for {dataset} for {env}"
                body = f"""\
Hi Team,

Conservice file {file_name} is already processed for {dataset} dataset.

"""
                email_details = {
                    'subject': subject,
                    'body': body,
                    'recipients': processed_file_email_recipients
                }
                kwargs['ti'].xcom_push(key=f'email_details_{dataset}', value=email_details)
                return 0
            # except FileNotFoundError:
            else:
                logging.info(
                    f"Conservice latest file for month {parameters.get('month')} was not found for {dataset} in the SFTP directory.")
                subject = f"Conservice latest file not found in SFTP for {dataset} for {env}"
                body = f"""\
Hi Team,

Conservice latest file for month {parameters.get('month')} was not found on date {parameters.get('run_date')} for {dataset} dataset in the SFTP directory.

"""
                email_details = {
                    'subject': subject,
                    'body': body,
                    'recipients': email_recipients
                }
                kwargs['ti'].xcom_push(key=f'email_details_{dataset}', value=email_details)
                return 0
        sftp.close()
        ssh.close()
    except (paramiko.AuthenticationException, paramiko.SSHException) as e:
        logging.error(f"SFTP connection error: {str(e)}")
        raise e
    except Exception as e:
        logging.error(f"An error occurred: {str(e)}")
        raise e


def move_file_to_processed_folder(dataset, **kwargs):
    try:
        sf_secret = get_snowflake_info()
        sftp_host = sf_secret['sftp_host']
        sftp_username = sf_secret['sftp_user']
        sftp_password = sf_secret['sftp_password']
        logging.info("All required SSM parameters are fetched")

        remote_file_path = kwargs['task_instance'].xcom_pull(key=f'remote_file_path_{dataset}')
        processed_remote_path = kwargs['task_instance'].xcom_pull(key=f'processed_remote_path_{dataset}')
        file_name = os.path.basename(remote_file_path)
        final_processed_remote_path = f"{processed_remote_path}/{file_name}"

        # Establish an SSH connection
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(sftp_host, username=sftp_username, password=sftp_password)
        # Create an SFTP client
        sftp = ssh.open_sftp()

        sftp.rename(remote_file_path, final_processed_remote_path)
        logging.info(f"File {file_name} successfully moved from {remote_file_path} to processed path {final_processed_remote_path}")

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
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, 'Conservice Datasets')
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch('Conservice Datasets', start_date, end_date, 1)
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
    copy_command_columns = Variable.get("conservice_copy_command_columns", deserialize_json=True)
    conservice_table_columns = Variable.get("conservice_table_columns", deserialize_json=True)
    task_instance = kwargs['task_instance']
    current_batch_id = task_instance.xcom_pull(key='Conservice Datasets')
    parameters = kwargs['task_instance'].xcom_pull(key='Parameters')
    run_date = parameters.get('run_date')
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
    task_id = 'conservice_rz_data'

    s.start_audit(snowflake_cur, dataset, sf_secret['schema'], dag.dag_id, task_id)
    sql = f""" COPY INTO {sf_secret['database']}.{sf_secret['schema']}.{dataset} ({conservice_table_columns[dataset]})
            FROM (SELECT {copy_command_columns[dataset]},'{current_batch_id}',current_Timestamp()
            FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_CONSERVICE_DATA/{dataset}/processed_files/run_date={run_date}/)
            FILE_FORMAT = (FORMAT_NAME = '{sf_secret['database']}.{sf_secret['schema']}.CONSERVICE_FILE_FORMAT');"""
    logging.info(f"Copy command: {sql}")
    snowflake_cur.execute(sql)
    res = snowflake_cur.fetchall()
    s.end_success_audit(res)
    snowflake_cur.close()


def choose_branch(dataset, **kwargs):
    condition = check_latest_file(dataset, kwargs)
    if condition == 0:
        return f'email_trigger_for_{dataset}'
    else:
        return f'sftp_to_s3_ingestion_glue_job_for_{dataset}'


def sftp_to_s3_ingestion_glue_job(dataset, **kwargs):
    aws_resources = initialize_aws_resources()
    sftp_to_s3_ingestion_glue_job_name = aws_resources['sftp_to_s3_ingestion_glue_job_name']
    sftp_to_s3_config_file_path = aws_resources['sftp_to_s3_config_file_path']

    parameters = kwargs['task_instance'].xcom_pull(key='Parameters')
    sftp_to_s3_ingestion_glue_job_var = GlueJobOperator(
        task_id=f'sftp_to_s3_ingestion_glue_job_{dataset}',
        job_name=sftp_to_s3_ingestion_glue_job_name,
        script_args={
            "--TASK_ID": f'sftp_to_s3_ingestion_glue_job_for_{dataset}',
            "--DAG_ID": dag.dag_id,
            "--config_file_path": sftp_to_s3_config_file_path,
            "--Source": dataset,
            "--Month": parameters.get('month'),
            "--Year": str(parameters.get('year'))
        },
        dag=dag, on_failure_callback=handle_error
    )
    sftp_to_s3_ingestion_glue_job_var.execute(kwargs)


def excel_to_csv_conversion_glue_job(dataset, **kwargs):
    aws_resources = initialize_aws_resources()
    excel_to_csv_conversion_glue_job_name = aws_resources['excel_to_csv_conversion_glue_job_name']
    excel_to_csv_config_file_path = aws_resources['excel_to_csv_config_file_path']

    parameters = kwargs['task_instance'].xcom_pull(key='Parameters')
    excel_to_csv_conversion_glue_job_var = GlueJobOperator(
        task_id=f'excel_to_csv_conversion_glue_job_{dataset}',
        job_name=excel_to_csv_conversion_glue_job_name,
        script_args={
            "--TASK_ID": f'excel_to_csv_conversion_glue_job_for_{dataset}',
            "--DAG_ID": dag.dag_id,
            "--config_file_path": excel_to_csv_config_file_path,
            "--Source": dataset,
            "--Month": parameters.get('month'),
            "--Year": str(parameters.get('year')),
            "--run_date": parameters.get('run_date')
        },
        dag=dag, on_failure_callback=handle_error
    )
    excel_to_csv_conversion_glue_job_var.execute(kwargs)


def check_edw_status(**kwargs):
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

get_dag_parameter_values = PythonOperator(
    task_id='get_dag_parameter_values',
    python_callable=get_parameter_values,
    op_kwargs={'batch_key': 'conservice'},
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)

run_dbt_task = DBTOperator(
    task_id='conservice_dbt_job',
    job_name=f"conservice-job-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:conservicedatasets --vars '{"conservice_batch_id": "{{ ti.xcom_pull(key="Conservice Datasets")}}"}' '''
    ],
    dag=dag,
    trigger_rule=TriggerRule.NONE_FAILED
)


def invoke_dataflow(args):
    dataset = args

    branch_operator = BranchPythonOperator(
        task_id=f'branch_operator_for_{dataset}',
        python_callable=choose_branch,
        op_kwargs={"dataset": dataset},
        provide_context=True,
        dag=dag,
        on_failure_callback=handle_error
    )

    email_trigger = PythonOperator(
        task_id=f'email_trigger_for_{dataset}',
        python_callable=send_email,
        op_kwargs={"dataset": dataset},
        provide_context=True,
        dag=dag,
        on_failure_callback=handle_error
    )
    sftp_to_s3_ingestion_glue_job_task = PythonOperator(
        task_id=f'sftp_to_s3_ingestion_glue_job_for_{dataset}',
        python_callable=sftp_to_s3_ingestion_glue_job,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    excel_to_csv_conversion_glue_job_task = PythonOperator(
        task_id=f'excel_to_csv_conversion_glue_job_for_{dataset}',
        python_callable=excel_to_csv_conversion_glue_job,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    copy_command = PythonOperator(
        task_id=f"invoke_dataflow_{dataset}",
        python_callable=copy_data_to_snowflake,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    move_file_to_remote_processed_folder_task = PythonOperator(
        task_id=f"move_file_to_remote_processed_folder_for_{dataset}",
        python_callable=move_file_to_processed_folder,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    start >> sensor_task >> get_dag_parameter_values >> start_conservice_batch >> branch_operator
    branch_operator >> [email_trigger, sftp_to_s3_ingestion_glue_job_task]
    email_trigger >> end
    sftp_to_s3_ingestion_glue_job_task >> excel_to_csv_conversion_glue_job_task >> copy_command >> move_file_to_remote_processed_folder_task >> run_dbt_task >> run_cz_conservice_dag >> end

    return [branch_operator, email_trigger, sftp_to_s3_ingestion_glue_job_task,
            excel_to_csv_conversion_glue_job_task, copy_command, move_file_to_remote_processed_folder_task]


if len(datasets) == 0:
    start >> end
else:
    tasks = [invoke_dataflow(args) for args in datasets]

tasks
