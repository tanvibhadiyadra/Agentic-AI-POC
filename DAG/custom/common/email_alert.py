from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import smtplib
import boto3
from datetime import datetime
from airflow.configuration import conf
import logging
import pandas as pd
from io import BytesIO
from airflow.models import Variable
import time
from botocore.exceptions import ClientError


# get boto3 client for required service
def _get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    client = _get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource['Parameter']['Value']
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


# reading airflow log events from cloudwatch
def read_log_events(log_group_name, log_stream_name, skipped_task):
    client = _get_boto_client('logs')
    attempt = 2
    logs = []
    for i in range(attempt):
        try:
            response = client.get_log_events(
                logGroupName=log_group_name,
                logStreamName=log_stream_name
            )
            events = response['events']
            for event in events:
                message = event['message']
                if skipped_task:
                    if 'ERROR' in message and 'taskinstance' in message:
                        logs.append(message)
                else:
                    if 'ERROR' in message and 'standard_task_runner' in message:
                        logs.append(message)
                    elif 'Task exited with return code -9' in message and 'local_task_job_runner' in message:
                        logs.append(message)
            task_result = '\n'.join(logs)
            return task_result  # Exit the loop if successful
        except ClientError as err:
            if err.response['Error']['Code'] == 'ResourceNotFoundException':
                logging.info(f"Error: Log group or log stream not found: {log_group_name} / {log_stream_name}")
            else:
                logging.error(f"Unexpected error: {err}")
            if i < attempt - 1:  # Retry if not on the last attempt
                time.sleep(5)
            else:
                logging.error("Max retry attempts reached. Exiting.")


# reading dag owner csv file for recepients and teams
def fetch_dag_owner_details(context, recipients=None):

    alert_recipients = []
    team = None

    if recipients:
        if isinstance(recipients, str):
            alert_recipients.append(recipients)
        elif isinstance(recipients, list):
            alert_recipients = recipients

    env = Variable.get("env")
    dag_id = context['ti'].dag_id

    if len(alert_recipients) == 0 and env != 'dev':
        account_id = Variable.get("account_id")
        s3 = boto3.client('s3')

        try:
            mwaa_account_type = Variable.get("mwaa_account_type")
        except Exception:
            mwaa_account_type = None

        if mwaa_account_type:
            file_content = s3.get_object(Bucket=f'datalake-jobs-code-{env}-invh', Key='dna-datalake-airflow/dag/custom/common/dag-owner-mappings.csv')['Body'].read()
        else:
            file_content = s3.get_object(Bucket=f'datalake-jobs-code-{env}-us-east-1-{account_id}-invh', Key='dna-datalake-airflow/dag/custom/common/dag-owner-mappings.csv')['Body'].read()

        dag_df = pd.read_csv(BytesIO(file_content))
        dag_df = dag_df[dag_df['dag_id'] == dag_id]

        team_list = dag_df['team'].to_list()
        if len(team_list) > 0:
            team = team_list[0]
        emails = dag_df['emails'].to_list()
        if len(emails) > 0:
            emails = emails[0].split(",")

        alert_recipients = emails

    # default alert recipient
    if len(alert_recipients) == 0:
        alert_recipients = _get_ssm_value('/apps/airflow/alert_recipient')

    return alert_recipients, team


# send mail notification based on airflow context
def email_alert(context, recipients=None):
    task_instances = context['dag_run'].get_task_instances()
    obj = _get_smtp_obj()
    env = _get_ssm_value('env')
    environment = env.upper()

    logging.info("Below Log messages are from email alert function")

    failed_tasks = []
    tasks_log = []
    task_try_number = []
    log_messages = []

    logging.info(context['dag_run'].state)

    for ti in task_instances:
        current_state = ti.current_state()

        if current_state in ('failed', 'skipped'):
            skipped_task = (current_state == 'skipped' and context['dag_run'].state == "failed")

            base_url = f'http://airflow.{env}.aws.invh.net:8080'
            link = ti.log_url.replace('http://localhost:8080', base_url)

            dag_id = context['dag_run'].dag_id
            run_id = context['dag_run'].run_id
            task_id = ti.task_id
            attempt = ti.try_number-1
            log_group_name = f'airflow-datalake-{env}-mwaa-2-7-2-Task'
            run_id_formatted = run_id.replace(':', '_')
            log_stream_name = f'dag_id={dag_id}/run_id={run_id_formatted}/task_id={task_id}/attempt={attempt}.log'  # noqa
            task_result = read_log_events(log_group_name, log_stream_name, skipped_task)
            if task_result:
                failed_tasks.append(task_id)
                tasks_log.append(link)
                task_try_number.append(attempt)
                log_messages.append(task_result)

    dag_id = context['ti'].dag_id

    alert_recipients, team = fetch_dag_owner_details(context, recipients)

    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    smtp_body = """
    <html>
    <head>
        <style>
            table {
                border-collapse: collapse;
                width: 100%;
            }
            table, th, td {
                border: 1px solid black;
                text-align: left;
            }
            th, td {
                padding: 6px;
            }
            th {
                text-align: center;
            }
        </style>
    </head>
    <body>
        <h3>Following tasks are failing</h3>
        <table>
            <tr>
                <th>Failed Task Name</th>
                <th>Run Attempt Number</th>
                <th>Task Link</th>
                <th>Error Messages</th>
            </tr>
    """
    if failed_tasks or task_try_number or tasks_log or log_messages:

        for failed_task, task_try_numbers, task_link, log_message in zip(
            failed_tasks, task_try_number, tasks_log, log_messages
        ):

            smtp_body += f"""
                <tr>
                    <td>{failed_task}</td>
                    <td style="text-align: center;">{task_try_numbers}</td>
                    <td><a href="{task_link}">{task_link}</a></td>
                    <td>{log_message}</td>
                </tr>
        """

        smtp_body += """
            </table>
        </body>
        </html>
        """

        # create MIME object
        msg = MIMEMultipart('alternative')
        if team:
            msg['Subject'] = f"Alert for '{team}' Team: '{dag_id}' failed on {environment} Environment"
        else:
            msg['Subject'] = f"Alert: '{dag_id}' failed on {environment} Environment"

        if environment == 'PROD':
            msg['X-Priority'] = '2'
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)

        if isinstance(alert_recipients, str):
            msg['To'] = alert_recipients
        else:
            msg['To'] = ", ".join(alert_recipients)

        # send mail and close smtplib object connection
        logging.info(f"Sending email to:{alert_recipients}")
        obj.sendmail(
            to_addrs=alert_recipients,
            from_addr=smtp_from,
            msg=msg.as_string()
        )


def email_on_success(context, recipients=None):
    obj = _get_smtp_obj()
    env = _get_ssm_value('env')
    environment = env.upper()
    dag_id = context['ti'].dag_id

    alert_recipients, team = fetch_dag_owner_details(context, recipients)
    alert_recipients.remove('event-50h41086@dtdg.co')
    dag_run = context['dag_run']

    # try block added to avoid failure if they call this function in task level
    try:
        start_date = dag_run.start_date.strftime('%Y-%m-%d %H:%M:%S')
        end_date = dag_run.end_date.strftime('%Y-%m-%d %H:%M:%S')
        start_time = datetime.strptime(start_date, '%Y-%m-%d %H:%M:%S')
        end_time = datetime.strptime(end_date, '%Y-%m-%d %H:%M:%S')
        duration = str(end_time - start_time)
        duration = duration.replace(":", "h, ", 1)  # Replace first colon with "h"
        duration = duration.replace(":", "m, ", 1)  # Replace second colon with "m"
        duration = duration + "s"
        execution_date = context['execution_date']
        execution_time = execution_date.strftime('%Y-%m-%d %H:%M:%S')
    except Exception:
        execution_time = 0
        duration = 0

    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_body = f"""
    <html>
    <head></head>
    <body>
        <table>
            <tr>
                <td>DAG ID:</td>
                <td>{dag_id}</td>
            </tr>
            <tr>
                <td>Message:</td>
                <td>'{dag_id}' DAG job succeeded, triggered at {execution_time} CST</td>
            </tr>
            <tr>
                <td>Status:</td>
                <td>Succeeded</td>
            </tr>
            <tr>
                <td>Duration:</td>
                <td>{duration}</td>
            </tr>
        </table>
    </body>
    </html>
    """
    # create MIME object
    msg = MIMEMultipart('alternative')
    msg['Subject'] = f"DAG Succeeded: '{dag_id}' job completed on {environment} Environment"
    msg['From'] = smtp_from
    mime_body = MIMEText(smtp_body, 'html')
    msg.attach(mime_body)

    if isinstance(alert_recipients, str):
        msg['To'] = alert_recipients
    else:
        msg['To'] = ", ".join(alert_recipients)

    # send mail and close smtplib object connection
    logging.info(f'Sending email to:{alert_recipients}')

    obj.sendmail(
        to_addrs=alert_recipients,
        from_addr=smtp_from,
        msg=msg.as_string()
    )
