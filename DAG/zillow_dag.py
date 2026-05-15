from airflow import DAG
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import BranchPythonOperator
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import smtplib
from datetime import date, datetime, timedelta
from airflow.configuration import conf
import os
import re
import requests
import csv
import traceback
import json
from custom.common.batch import new_batch
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

today = datetime.now().strftime("%m-%d-%Y")


def get_timestamp():
    current = datetime.now()
    return current.strftime('%Y%m%d%H%M%S')


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')

    snf_acc_param = ssm_client.get_parameter(
        Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    snf_user_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')

    snf_key_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    dbt_token_param = ssm_client.get_parameter(
        Name='/dbt/token', WithDecryption=True)
    dbt_token_value = dbt_token_param.get('Parameter').get('Value')

    dbt_account_param = ssm_client.get_parameter(
        Name='/dbt/account_id', WithDecryption=True)
    dbt_account_value = dbt_account_param.get('Parameter').get('Value')
    dbt_account_id = int(dbt_account_value)
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value,
               'dbt_token_value': dbt_token_value,
               'dbt_account_id': dbt_account_id}

    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'ZILLOW'
    env_var['stage'] = 'STG_ZILLOW_DATA'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


env = Variable.get("env")
# For copy command


def handle_error(context):
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.info(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    try:
        error_json_object = json.dumps(
            ''.join(
                traceback.format_exception(
                    etype=type(exception),
                    value=exception, tb=exception.__traceback__)).strip())
        logging.info(error_json_object)
        file_name = (
            f"zillow/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def get_csv_url(content):
    # Regular expression pattern to match the CSV URL in the content
    url_pattern = r'https?:.*\.csv'
    csv_url = re.search(url_pattern, content)
    logging.info(csv_url)
    if not csv_url:
        url_pattern = r'https?://.*(\n.*)\.csv'
        csv_url = re.search(url_pattern, content)
        logging.info(csv_url)
        url = csv_url[0].replace("\n", "").replace(
            " ", "").replace("=", "").replace('"', '')
        url = re.sub(r'\s+', '', url)
        return url
    return csv_url[0]


def get_email_date(content):
    ptn = r"(report for )((Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s\d{1,2},\s\d{4})"
    match_data = re.search(ptn, content)
    match_date = match_data.group(2)
    if match_date:
        email_date = datetime.strptime(match_date, "%b %d, %Y").date()
        return email_date
    else:
        return None


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


bucket_name = f'datalake-data-and-analytics-{env}-invh'
folder_path = 'zillow/raw-mail/'


def check_latest_file():
    s3 = boto3.client('s3')
    bucket_name = f'datalake-data-and-analytics-{env}-invh'
    folder_path = 'zillow/raw-mail/'
    ignored_file_name = 'zillow/raw-mail/AMAZON_SES_SETUP_NOTIFICATION'

    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=folder_path)
    file_list = []

    if 'Contents' in response:
        for obj in response['Contents']:
            file_list.append(obj['Key'])
    if ignored_file_name in file_list:
        file_list.remove(ignored_file_name)
    logging.info(file_list)

    if len(file_list) > 0:
        logging.info("New File Received Today")
        return 1
    else:
        logging.info("No New file received today")
        return 0


def process_csv_and_list_files(**kwargs):
    timestamp = get_timestamp()
    run_date = date.today().strftime('%Y-%m-%d')
    folder_name = f'file_received_date={run_date}'
    s3 = boto3.client('s3')
    bucket_name = f'datalake-data-and-analytics-{env}-invh'
    folder_path = 'zillow/raw-mail/'
    ignored_file_name = 'zillow/raw-mail/AMAZON_SES_SETUP_NOTIFICATION'

    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=folder_path)
    file_list = []

    if 'Contents' in response:
        for obj in response['Contents']:
            file_list.append(obj['Key'])
    if ignored_file_name in file_list:
        file_list.remove(ignored_file_name)
    logging.info(file_list)

    date_list = []

    for file_key in file_list:
        try:
            data = s3.get_object(Bucket=bucket_name, Key=file_key)
            contents = data['Body'].read().decode("utf-8")
            parts = file_key.split("/")
            file_name = parts[-1]
            # print(contents)
            try:
                csv_url = get_csv_url(contents)
            except Exception as e:
                logging.error('Invalid CSV URL :' + str(e))
                f_name = 'error-mail'
                move_file(f_name, file_name, file_key)
                raise (e)

            email_date = str(get_email_date(contents))
            date_list.append(email_date)

            session = requests.Session()
            raw_data = session.get(csv_url)
            decoded_content = raw_data.content.decode('utf-8').splitlines()
            reader = csv.reader(decoded_content, delimiter=',')
            rows = list(reader)

            for row in range(0, len(rows)):
                if row == 0:
                    rows[row].append('email_date')
                else:
                    rows[row].append(email_date)

            csv_file_path = '/tmp/data.csv'
            with open(csv_file_path, 'w', newline='') as csvfile:
                writer = csv.writer(csvfile)
                writer.writerows(rows)

            try:
                file_path = ('zillow/listing/'+folder_name+'/' +
                             file_name+'_listing_file_received_date_' +
                             timestamp+'.csv')
                final_folder_name = 'processed-mail'
                s3.upload_file(csv_file_path, bucket_name, file_path)
                move_file(final_folder_name, file_name, file_key)
            except Exception as e:
                logging.error("Error occurred during upload:", str(e))
                raise (e)

            os.remove('/tmp/data.csv')
        except Exception as e:
            f_name = 'error-mail'
            move_file(f_name, file_name, file_key)
            raise (e)
    report_date = max(date_list)
    kwargs['ti'].xcom_push(key='zillow_file_email_date', value=report_date)


def move_file(folder_name, file_name, file_key):
    s3 = boto3.client('s3')
    bucket_name = f'datalake-data-and-analytics-{env}-invh'
    dest_path = ('zillow/'+folder_name+'/'+file_name)
    s3.copy_object(CopySource={'Bucket': bucket_name, 'Key': file_key},
                   Bucket=bucket_name,
                   Key=dest_path)
    s3.delete_object(Bucket=bucket_name, Key=file_key)


def copy_to_zillow_table(**kwargs):
    task_instance = kwargs['task_instance']
    zillow_batch_id = task_instance.xcom_pull(key='Zillow Listings')
    s = snowflake_audit()
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    snowflake_cur = set_connection_to_snowflake(sf_secret)
    try:
        task_id = 'copy_to_zillow_table_task'
        s.start_audit(snowflake_cur, 'zillow', sf_secret['schema'],
                      dag.dag_id, task_id)

        # insert new data into zillow Table

        sql = f"""copy into
        {sf_secret['database'] }.{sf_secret['schema']}.LISTINGS
            (LISTINGID,
            LISTING_NAME,
            LISTING_ADDRESS,
            LISTING_UNIT,
            LISTING_CITY,
            LISTING_STATE,
            MONTH_TO_DATE_ACTIVE_DAYS,
            DATE_RANGES_ACTIVE,
            TOTAL_DAYS_ON_SITE,
            TOTAL_VIEWS,
            TOTAL_EMAIL_CONTACTS,
            TOTAL_PHONE_CONTACTS,
            TOTAL_SHARES,
            TOTAL_FAVORITES,
            TOTAL_CLICKS,TOTAL_IMPRESSIONS,DATE_RANGES_ON_LISTING_SPOTLIGHT,email_date,
            ETL_INSERTED_TIMESTAMP, BATCH_ID
            )
            from (select $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,
            $16,$17,$18,
            current_Timestamp() as ETL_INSERTED_TIMESTAMP,
            '{zillow_batch_id}' AS BATCH_ID
            from @{sf_secret['database']}.{sf_secret['schema']}.{sf_secret[
                'stage']}/listing/
            ) FILE_FORMAT = ( FORMAT_NAME ={sf_secret['database']}.{sf_secret[
                'schema'] }.ZILLOW_FILE_FORMAT);"""
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        s.end_failure_audit(err)
        raise (err)


def send_email():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    snowflake_cur = set_connection_to_snowflake(sf_secret)
    sql_temp = f"""create or replace temp
    table {sf_secret['database']}.{sf_secret['schema']}.tmp_DateSeries as
    SELECT (CURRENT_DATE()-1) - SEQ4() AS org_date
    FROM TABLE(GENERATOR(ROWCOUNT => 30))"""
    snowflake_cur.execute(sql_temp)
    sql = f"""
    SELECT org_date
    FROM {sf_secret['database']}.{sf_secret['schema']}.tmp_DateSeries  ds
    LEFT JOIN (select distinct email_date
        from {sf_secret['database']}.{sf_secret['schema']}.listings
        where email_date >= CURRENT_DATE() - 30) t
        ON ds.org_date = t.email_date
    WHERE t.email_date IS NULL
    Order by ds.org_date"""
    snowflake_cur.execute(sql)
    res = snowflake_cur.fetchall()
    date_list = []
    for row in res:
        date_list.append(row[0])

    date_strings = [str(d) for d in date_list]

    obj = get_smtp_obj()
    ALERT_TO = []
    auxiliaryList = Variable.get(
        "zillow_email_recipient", deserialize_json=True)
    for key in auxiliaryList.keys():
        ALERT_TO.append(auxiliaryList[key])

    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    msg = MIMEMultipart()

    smtp_body = f"""
        <html>
             <body>
             <p>Hi Team, </p>
            <p>We not received any Zillow report for the below date's <br/>
            <br/><b>{date_strings} </b>
            </p>
            As we checked on the date:{today} for the last 30 days.
            </p><p>Please check</p>
             </body>
         </html>
           """
    msg['Subject'] = "Zillow file not received (" + env + ")"
    msg['From'] = smtp_from
    mime_body = MIMEText(smtp_body, 'html')
    msg.attach(mime_body)

    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


def choose_branch(**kwargs):
    condition = check_latest_file()
    if condition == 0:
        return 'email_trigger'
    else:
        return 'process_and_list_task'


def start_batch(**kwargs):
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    snowflake_cur = set_connection_to_snowflake(sf_secret)

    sql = f"""select max(email_date)
        from {sf_secret['database'] }.{sf_secret['schema']}.listings
        """
    snowflake_cur.execute(sql)
    res = snowflake_cur.fetchall()
    max_date = str(res[0][0])
    task_instance = kwargs['task_instance']
    report_date = task_instance.xcom_pull(key='zillow_file_email_date')
    if (max_date < report_date):
        batch = new_batch('Zillow Listings', max_date, report_date, 1)
    else:
        batch = new_batch('Zillow Listings', report_date, max_date, 1)
    kwargs['ti'].xcom_push(key='Zillow Listings', value=batch.get('batch_id'))


with DAG('zillow_email_workflow',
         catchup=False,
         schedule_interval='0 13 * * *',
         max_active_runs=1,
         on_failure_callback=email_alert,
         dagrun_timeout=timedelta(minutes=60),
         default_args=default_args) as dag:
    start = DummyOperator(task_id="start_dag", dag=dag)
    end = DummyOperator(task_id="end_dag", dag=dag, trigger_rule=TriggerRule.ONE_SUCCESS)

    copy_to_zillow_table_task = PythonOperator(
        task_id='copy_to_zillow_table_task',
        python_callable=copy_to_zillow_table,
        dag=dag, on_failure_callback=handle_error
    )

    run_task = DBTOperator(
        task_id='dbt_trigger_job',
        job_name=f"zillow-listings-{env}-invh",
        steps_override=[
            '''dbt run --select "rcz_zillow_listings tz_listings_metrics" --vars '{"zillow_listings_batch_id": "{{ ti.xcom_pull(key="Zillow Listings")}}", "syndication_data_source": "ZILLOW"}' '''],
        dag=dag, timeout=5400, check_interval=120)

    run_cz_syndication_metrics_workflow = TriggerDagRunOperator(
        task_id="cz_syndication_metrics_workflow",
        trigger_dag_id="cz-syndication-metrics-workflow",
        conf={
            "source": "ZILLOW",
            "batch_id": "{{ti.xcom_pull(key='Zillow Listings')}}"
        },
        dag=dag
    )

    process_and_list_task = PythonOperator(
        task_id='process_and_list_task',
        python_callable=process_csv_and_list_files,
        dag=dag, on_failure_callback=handle_error
    )

    email_trigger = PythonOperator(
        task_id='email_trigger',
        python_callable=send_email,
        provide_context=True, on_failure_callback=handle_error
    )

    condition = check_latest_file()
    branch_operator = BranchPythonOperator(
        task_id='branch_operator',
        python_callable=choose_branch,
        provide_context=True, on_failure_callback=handle_error
    )

    start_zillow_batch = PythonOperator(
        task_id='start_zillow_batch',
        python_callable=start_batch,
        op_kwargs={'batch_key': 'response'},
        provide_context=True, on_failure_callback=handle_error, dag=dag
    )
    start >> branch_operator

    email_trigger >> end
    process_and_list_task >> start_zillow_batch >> copy_to_zillow_table_task
    copy_to_zillow_table_task >> run_task >> run_cz_syndication_metrics_workflow >> end
    branch_operator >> [email_trigger, process_and_list_task]
