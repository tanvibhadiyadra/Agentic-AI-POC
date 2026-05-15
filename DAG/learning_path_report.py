from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
import boto3
import logging
from datetime import timedelta, datetime, date
from custom.common.email_alert import email_alert
from airflow.configuration import conf
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import smtplib
import json
import traceback
import re
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import BranchPythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from custom.common.batch import new_batch
import pytz
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
from airflow.utils.trigger_rule import TriggerRule
from custom.common.aws_utility import aws_utility

default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 2
}

dag = DAG(
    'learning-path-report-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 9 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)

currenttime = datetime.now()
time_stamp = currenttime.strftime('%Y%m%d%H%M%S')


def get_user__pass_info():
    logging.info('getting user and password info')
    ssm_client = aws_utility.create_client('ssm')

    env_value = Variable.get("env")
    snf_acc_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account')
    snf_user_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account/user')
    snf_key_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account/password')

    report_var = {
        'env': env_value,
        'snf_account': snf_acc_value,
        'snf_user': snf_user_value,
        'snf_key': snf_key_value,
        'snf_role': f"svc_{env_value}_etl_role",
    }

    if (env_value == 'prod'):
        report_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        report_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'

    report_var['schema'] = 'learnupon'
    report_var['audit_schema'] = 'PUBLIC'

    if (env_value == 'qa'):
        report_var['database'] = 'QA_RZ'
        report_var['database_audit'] = 'QA_AUDIT'
    elif (env_value == 'prod'):
        report_var['database'] = 'PROD_RZ'
        report_var['database_audit'] = 'PROD_AUDIT'
    else:
        report_var['database'] = 'DEV_RZ'
        report_var['database_audit'] = 'DEV_AUDIT'
    return report_var


def handle_error(context):
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    print(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    env = Variable.get('env')
    try:
        error_json_object = json.dumps(''.join(traceback.format_exception(
            etype=type(exception), value=exception, tb=exception.__traceback__)).strip())
        logging.info(error_json_object)
        file_name = f"learnupon/errors/error_date={execution_date}/{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json"
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object('datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.error(err)

        raise err


def get_csv_url(contents):
    url_pattern = r"https?://[^\s]+\.com/users/[^\s]+\?next=/angie/report_schedules/[^\s]+"
    # subject_pattern = r"Subject: Report: LearningPathReport"

    # if re.search(subject_pattern, contents):
    csv_url = re.search(url_pattern, contents)
    logging.info(csv_url)
    if csv_url:
        csv_url = csv_url.group()
        csv_url = csv_url + '&no_sso=true'
        logging.info(f'URL before Glue job execution: {csv_url}')
        return csv_url
    else:
        return None


def move_file(folder_name, file_name, file_key):
    s3 = boto3.client('s3')
    env = Variable.get('env')
    bucket_name = 'datalake-data-and-analytics-' + env + '-invh'
    dest_path = ('learnupon/learningpath/' + folder_name + '/' + file_name)
    s3.copy_object(CopySource={'Bucket': bucket_name, 'Key': file_key},
                   Bucket=bucket_name,
                   Key=dest_path)
    s3.delete_object(Bucket=bucket_name, Key=file_key)


def check_latest_file(kwargs):
    s3 = boto3.client('s3')
    env = Variable.get('env')
    bucket_name = 'datalake-data-and-analytics-' + env + '-invh'
    folder_path = 'learnupon/learningpath/raw-mail/'
    ignored_file_name = 'learnupon/learningpath/raw-mail/AMAZON_SES_SETUP_NOTIFICATION'
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=folder_path)
    logging.info(response)
    file_list = []
    invalid_file_list = []
    valid_file_list = []

    if 'Contents' in response:
        for obj in response['Contents']:
            key = obj['Key']
            if key != folder_path:
                file_list.append(key)
    if ignored_file_name in file_list:
        file_list.remove(ignored_file_name)
    if len(file_list) > 0:
        logging.info("New File Received Today")
        logging.info(file_list)
        for file_key in file_list:
            try:
                data = s3.get_object(Bucket=bucket_name, Key=file_key)
                contents = data['Body'].read().decode("utf-8")
                parts = file_key.split("/")
                file_name = parts[-1]
                csv_url = get_csv_url(contents)
                logging.info(csv_url)
                if not csv_url:
                    folder_path1 = 'error-mail'
                    move_file(folder_path1, file_name, file_key)
                    logging.info('file moved to error-mail')
                    invalid_file_list.append(file_name)
                else:
                    valid_file_list.append(file_name)
            except Exception as e:
                raise e
        if invalid_file_list and not valid_file_list:
            kwargs['ti'].xcom_push(key='IsInvalidFile', value=True)
            return 0
        elif valid_file_list:
            return 1
    else:
        logging.info("No New file received today")
        logging.info(file_list)
        kwargs['ti'].xcom_push(key='NoFile', value=True)
        return 0


def choose_branch(**kwargs):
    condition = check_latest_file(kwargs)
    if condition == 0:
        return 'email_trigger'
    else:
        return 'start_learningpath_batch'


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


today = datetime.now().strftime("%d-%m-%Y")


def send_email(**kwargs):

    obj = get_smtp_obj()
    ALERT_TO = []
    auxiliaryList = Variable.get(
        "learning_path_report_email_recipient", deserialize_json=True)
    for key in auxiliaryList.keys():
        ALERT_TO.append(auxiliaryList[key])

    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    msg = MIMEMultipart()
    task_instance = kwargs['task_instance']
    IsInvalidFile = task_instance.xcom_pull(key='IsInvalidFile')
    NoFile = task_instance.xcom_pull(key='NoFile')

    if IsInvalidFile:
        email_body = f"""
        <html>
             <body>
             <p>Hi Team, </p>
            <p>We received an invalid learning path report email for the date {today}
            </p><p> Please check</p>
             </body>
         </html>
           """
        email_subject = "Received an invalid learning path report email "
    elif NoFile:
        email_body = f"""
            <html>
                <body>
                <p>Hi Team, </p>
                <p>We did not receive any learning path report file for the date {today}
                </p><p> Please check</p>
                </body>
            </html>
            """
        email_subject = "learning path report file not received "

    msg['Subject'] = email_subject
    msg['From'] = smtp_from
    mime_body = MIMEText(email_body, 'html')
    msg.attach(mime_body)

    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


def process_csv():
    s3 = boto3.client('s3')
    env = Variable.get('env')
    bucket_name = 'datalake-data-and-analytics-' + env + '-invh'
    folder_path = 'learnupon/learningpath/raw-mail/'
    ignored_file_name = 'learnupon/learningpath/raw-mail/AMAZON_SES_SETUP_NOTIFICATION'

    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=folder_path)

    logging.info(response)
    file_list = []
    csv_url = None
    if 'Contents' in response:
        for obj in response['Contents']:
            key = obj['Key']
            last_modified = obj['LastModified']
            if key != folder_path:
                file_info = {'file_name': key, 'last_modified': last_modified}
                file_list.append(file_info)
                # file_list.append(key)
    file_list = [file for file in file_list if file['file_name'] != ignored_file_name]
    sorted_file_list = sorted(file_list, key=lambda x: x['last_modified'])

    if sorted_file_list:
        first_file_name = sorted_file_list[0]['file_name']
        logging.info(f"First file from sorted list: {first_file_name}")

        try:
            data = s3.get_object(Bucket=bucket_name, Key=first_file_name)
            contents = data['Body'].read().decode("utf-8")

            try:
                csv_url = get_csv_url(contents)
                logging.info(csv_url)

            except Exception as e:
                logging.error('Invalid csv url:' + str(e))
                raise e

        except Exception as e:
            logging.error("Error processing data in raw_mail")
            raise e
    else:
        logging.info("No files available to process.")
    return csv_url


def move_file_to_processed():
    s3 = boto3.client('s3')
    env = Variable.get('env')
    bucket_name = 'datalake-data-and-analytics-' + env + '-invh'
    folder_path = 'learnupon/learningpath/raw-mail/'
    ignored_file_name = 'learnupon/learningpath/raw-mail/AMAZON_SES_SETUP_NOTIFICATION'
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=folder_path)
    logging.info(response)
    file_list = []
    if 'Contents' in response:
        for obj in response['Contents']:
            key = obj['Key']
            last_modified = obj['LastModified']
            if key != folder_path:
                file_info = {'file_name': key, 'last_modified': last_modified}
                file_list.append(file_info)

    file_list = [file for file in file_list if file['file_name'] != ignored_file_name]
    sorted_file_list = sorted(file_list, key=lambda x: x['last_modified'])
    if sorted_file_list:
        first_file_info = sorted_file_list[0]
        file_key = first_file_info['file_name']
        parts = file_key.split("/")
        file_name = parts[-1]
        folder_path2 = 'processed-mail'
        try:
            move_file(folder_path2, file_name, file_key)
            logging.info('file moved to processed-mail')
        except Exception as e:
            raise e


def get_time_stamp():
    current = datetime.now()
    return current.strftime('%Y%m%d%H%M%S')


def target_file_location():
    env = Variable.get('env')
    s3 = boto3.client('s3')
    bucket_name = 'datalake-data-and-analytics-' + env + '-invh'
    folder_path = 'learnupon/learningpath/raw-mail/'
    ignored_file_name = 'learnupon/learningpath/raw-mail/AMAZON_SES_SETUP_NOTIFICATION'
    run_date = date.today().strftime('%Y-%m-%d')
    run_datetime = datetime.now().strftime('%Y%m%d')
    folder_name = f'file_received_date={run_date}'
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=folder_path)
    logging.info(response)
    file_list = []

    if 'Contents' in response:
        for obj in response['Contents']:
            key = obj['Key']
            last_modified = obj['LastModified']
            if key != folder_path:
                file_info = {'file_name': key, 'last_modified': last_modified}
                file_list.append(file_info)

    target_location = None
    file_list = [file for file in file_list if file['file_name'] != ignored_file_name]
    sorted_file_list = sorted(file_list, key=lambda x: x['last_modified'])

    if sorted_file_list:
        first_file_info = sorted_file_list[0]
        file_key = first_file_info['file_name']
        parts = file_key.split("/")
        file_name = parts[-1]
        target_location = ('learnupon/learningpath/report/'+folder_name +
                           '/'+file_name+'_report_received_date_' + run_datetime + '.csv')

    logging.info(target_location)
    return target_location


def Transfer_data_to_sf(**kwargs):
    task_instance = kwargs['task_instance']
    learningpath_batch_id = task_instance.xcom_pull(key='LearningPathReport')
    sf_info = get_user__pass_info()
    params_sf = {
        'account': sf_info['snf_account'],
        'snowflake_user': sf_info['snf_user'],
        'password': sf_info['snf_key'],
        'warehouse': sf_info['warehouse'],
        'database': sf_info['database'],
        'schema': sf_info['schema'],
        'snowflake_role': sf_info['snf_role']
    }

    snowflake_cur = SnowflakeCursor(params_sf)
    s = snowflake_audit()
    target_location = str(target_file_location())
    try:
        task_id = 'Transfer_data_to_sf'
        s.start_audit(snowflake_cur, 'learningpathreport', sf_info['schema'], dag.dag_id, task_id)
        target_location_1 = target_location.replace('learnupon/', '')

        next_batch_id = str(learningpath_batch_id)
        command = f"""COPY INTO {sf_info['database']}.{sf_info['schema']}.learning_path_report(ENROLLMENT_ID
        ,LEARNING_PATH_ID,LEARNING_PATH,USER_ID,EMPLOYEE_ID,FULL_NAME,EMAIL,FIRST_NAME,LAST_NAME,POSITION,
        JOB_FUNCTION,DEPARTMENT,ORIGINAL_HIRE_DATE,LAST_HIRE_DATE,MANAGER,IS_MANAGER,LP_TYPE,LP_ENROLLMENT_DATE,LP_DUE_DATE,LP_START_DATE,
        LP_LAST_ACCESSED_DATE,LP_COMPLETED_DATE,LP_ENROLLMENT_STATUS,LP_COMPLETION_PERCENT,COURSE_ID,COURSE_NAME,PROGRESS,ENROLLED,PERCENTAGE_COMPLETE,SCORE,STARTED,
        LAST_ACCESSED,COMPLETED,IS_NEXT_COURSE,PASS_MARK,USERS_GROUPS,COURSE_ACCESS_EXPIRY,OVERDUE,DUE_DATE,LAST_ACCESSED_MODULE,LOGIN_ENABLED,ENROLLMENT_SOURCE,
        CERTIFICATE_NAME,CERTIFICATION_EXPIRY,AUTO_RECERTIFICATION,REATTEMPT_ALLOWED,ETL_INSERTED_TIMESTAMP,BATCH_ID)
        FROM (
            select $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
            $21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38,$39,$40,
            $41,$42,$43,$44,$45,$46,convert_timezone('UTC', current_timestamp())::DATETIME,'{next_batch_id}'
            from @STG_DA_LEARNUPON_DATA/""" + target_location_1 + """
        ) FILE_FORMAT = (TYPE = CSV, SKIP_HEADER = 1, FIELD_DELIMITER = '#');"""
        logging.info(f"Copy command: {command}")
        snowflake_cur.execute(command)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as e:
        s.end_failure_audit(e)
        raise e


def start_batch(**kwargs):
    LATZ = pytz.timezone('America/Los_Angeles')
    datetime_la = datetime.now(LATZ)
    batch = new_batch('LearningPathReport', datetime_la, datetime_la, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key='LearningPathReport', value=batch.get('batch_id'))


start = DummyOperator(task_id="start_dag", dag=dag)

end = DummyOperator(task_id="end_dag", trigger_rule=TriggerRule.ONE_SUCCESS, dag=dag)


def get_login_url():
    logging.info('getting login url info')
    ssm_client = aws_utility.create_client('ssm')
    login_url_value = aws_utility.get_param_value(ssm_client, '/learning_path_report/login_url')
    return login_url_value


glue_job_task = GlueJobOperator(
    task_id='glue_job_task',
    job_name=f"datalake-reportdownload-{Variable.get('env')}-invh",
    script_args={
        '--url': str(process_csv()),
        '--login_url': str(get_login_url()),
        '--target_location': str(target_file_location()),
        '--DAG_ID': dag.dag_id,
        '--TASK_ID': 'glue_job_task'
    },
    dag=dag
)

move_file_to_processed_folder = PythonOperator(
    task_id='move_file_to_processed_folder',
    python_callable=move_file_to_processed,
    provide_context=True,
    dag=dag,
)

Transfer_data_to_rz = PythonOperator(
    task_id='Transfer_data_to_rz',
    python_callable=Transfer_data_to_sf,
    provide_context=True, dag=dag,
    on_failure_callback=handle_error
)


email_trigger = PythonOperator(
    task_id='email_trigger',
    python_callable=send_email, dag=dag,
    provide_context=True, on_failure_callback=handle_error
)

branch_operator = BranchPythonOperator(
    task_id='branch_operator',
    python_callable=choose_branch, dag=dag,
    provide_context=True, on_failure_callback=handle_error
)

start_learningpath_batch = PythonOperator(
    task_id='start_learningpath_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'response'},
    provide_context=True,
    on_failure_callback=handle_error, dag=dag
)

run_task = DBTOperator(
    task_id='dbt_trigger_job',
    job_name=f"learningpath-report-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select rcz_learning_path_report --vars '{"learning_path_report_batch_id":
        "{{ ti.xcom_pull(key="LearningPathReport")}}"}' ''',
        '''dbt run --select tz_learning_path_report --vars '{"learning_path_report_batch_id":
        "{{ ti.xcom_pull(key="LearningPathReport")}}"}' '''],
    dag=dag, timeout=5400, check_interval=120)

run_cz_learning_path_workflow = TriggerDagRunOperator(
    task_id="cz_learning_path_workflow",
    trigger_dag_id="cz-learning-path-workflow",
    conf={
        "learning_path_batch_id": "{{ti.xcom_pull(key='LearningPathReport')}}"
    },
    dag=dag,
)

start >> branch_operator
branch_operator >> email_trigger >> end
branch_operator >> start_learningpath_batch >> glue_job_task >> Transfer_data_to_rz
Transfer_data_to_rz >> move_file_to_processed_folder >> run_task
run_task >> run_cz_learning_path_workflow >> end
