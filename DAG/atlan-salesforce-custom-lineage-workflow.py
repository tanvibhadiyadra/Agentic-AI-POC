from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from datetime import datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.models import Variable
from custom.common.email_alert import email_alert, email_on_success
import boto3
import logging
import smtplib
import pandas as pd
from io import StringIO
from airflow.configuration import conf

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2023, 8, 1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'atlan-salesforce-custom-lineage-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 6 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=200),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


def get_ssm_value(name):
    """
    Fetches the value of an AWS Systems Manager (SSM) Parameter Store entry.

    :param name: The name of the parameter in SSM.
    :return: The value of the parameter.
    """
    client = boto3.client('ssm', region_name='us-east-1')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    return resource.get('Parameter').get('Value')


def get_smtp_obj():
    """
    Creates and returns an SMTP object for sending emails.

    :return: SMTP object configured with SMTP credentials.
    """
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def get_file_from_S3():
    """
    Retrieves a CSV file from an S3 bucket and loads it into a Pandas DataFrame.

    :return: Pandas DataFrame containing CSV file data.
    """
    env = Variable.get('env')
    s3 = boto3.client("s3")
    bucket_name = f"datalake-data-and-analytics-{env}-invh"
    file_key = "atlan/custome-salesforce-lineage/snowflake_unmerged.csv"
    obj = s3.get_object(Bucket=bucket_name, Key=file_key)
    csv_data = obj["Body"].read().decode("utf-8")
    return pd.read_csv(StringIO(csv_data))


def smtp_body(objects_df):
    """
    Generates an HTML email body containing a table with the provided DataFrame.

    :param objects_df: DataFrame containing objects that cannot be included in lineage.
    :return: HTML-formatted email body as a string.
    """
    return f"""
    <html>
    <head></head>
    <body>
    <h3>Atlan Salesforce Custom Lineage</h3>
    <h3>Objects listed cannot be included in lineage using custom lineage Workflow</h3>
    {objects_df.to_html()}
    </body></html>
    """


def send_email():
    """
    Sends an email notification with the list of unmerged objects in Salesforce lineage.
    """
    objects_df = get_file_from_S3()
    email_body = smtp_body(objects_df)
    recipient_emails = get_ssm_value('/atlan/snowflake-unmerged-objects-receipents-mail').split(",")
    try:
        for recipient_email in recipient_emails:
            try:
                obj = get_smtp_obj()
                smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                msg = MIMEMultipart('alternative')
                msg['From'] = smtp_from
                msg['To'] = recipient_email
                msg['Subject'] = "Atlan Salesforce Custom Lineage"
                msg.attach(MIMEText(email_body, 'html'))
                obj.sendmail(from_addr=smtp_from, to_addrs=recipient_email, msg=msg.as_string())
                obj.quit()
            except smtplib.SMTPRecipientsRefused:
                continue
    except Exception as e:
        logging.error("An error occurred:", e)


def fetch_qualified_name():
    """
    Fetches qualified names for Snowflake and Salesforce environments based on the current execution environment.
    """
    env = Variable.get('env')
    global snf_qualified_name, sf_qualified_name, sf_table_loc

    if env.upper() == 'DEV':
        snf_qualified_name = 'default/snowflake/1695644311'
        sf_qualified_name = 'default/salesforce/1703584489'
        sf_table_loc = 'default/snowflake/1695644311/DEV_RZ/INVH_SALESFORCE/'
    elif env.upper() == 'PROD':
        snf_qualified_name = 'default/snowflake/1696243581'
        sf_qualified_name = 'default/salesforce/1703584489'
        sf_table_loc = 'default/snowflake/1696243581/PROD_RZ/INVH_SALESFORCE/'
    return snf_qualified_name, sf_qualified_name, sf_table_loc


def trigger_glue(**kwargs):
    """
    Triggers an AWS Glue job with required parameters from the Airflow DAG.
    """
    env = Variable.get('env')
    api_key = get_ssm_value('/atlan/api_key')
    base_url = get_ssm_value('/atlan/baseUrl')
    snf_qualified_name, sf_qualified_name, sf_table_loc = fetch_qualified_name()
    atlan_salesforce_glue_job = GlueJobOperator(
        task_id='atlan_salesforce_glue_job',
        job_name=f'atlan-custom-salesforce-lineage-{env}-invh',
        script_args={
            "--TASK_ID": 'atlan_salesforce_glue_job',
            "--DAG_ID": kwargs['dag'].dag_id,
            "--base_url": base_url,
            "--api_key": api_key,
            "--sf_qualified_name": sf_qualified_name,
            "--sf_table_loc": sf_table_loc,
            "--snf_qualified_name": snf_qualified_name
        },
        dag=dag
    )
    atlan_salesforce_glue_job.execute(context=kwargs)


# Define Airflow tasks
fetch_qualified_name_task = PythonOperator(
    task_id='fetch_qualified_name',
    python_callable=fetch_qualified_name,
    dag=dag
)

trigger_glue_task = PythonOperator(
    task_id='trigger_glue',
    python_callable=trigger_glue,
    dag=dag
)

send_email_task = PythonOperator(
    task_id='send_email_with_tables',
    python_callable=send_email,
    dag=dag
)


fetch_qualified_name_task >> trigger_glue_task >> send_email_task
