import logging
import smtplib
from datetime import date, datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
import boto3
import numpy as np
import psycopg2
from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python_operator import PythonOperator
from custom.common.email_alert import email_alert
from pandas import DataFrame
from io import StringIO


default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2023, 2, 28),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    'edw-audit-report-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='30 14 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=60)
)


def ssm_get_audit_data():
    rds_database_value = 'warehouse'
    rds_host_value = get_ssm_value('/users/governance_rds/endpoint')
    rds_user_value = get_ssm_value('/users/governance_rds/user')
    rds_pw_value = get_ssm_value('/users/governance_rds/password')

    conn_params = {
        'host': rds_host_value,
        'database': rds_database_value,
        'user': rds_user_value,
        'password': rds_pw_value
    }

    return conn_params


# get boto3 client for required service
def get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


# get decrypt value of mentioned parameter store
def get_ssm_value(name):
    client = get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
    return value


# get smtplib object using airflow config details
def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def send_email(audit_data, success_flag):

    # today's date
    date1 = date.today()
    filename = "EDW_detailed_report_" + date1.strftime("%Y_%d_%m") + ".csv"

    obj = get_smtp_obj()
    env = get_ssm_value('env')
    ALERT_TO = get_ssm_value('/apps/airflow/alert_recipient')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    env_val = env.upper()
    # create MIME object
    msg = MIMEMultipart()

    smtp_body = """
        <html>
    <head></head>
    <body>
    <p>Hi Team,</p>

    <p>Please find the spreadsheet attached below with the details of the tables loaded in today's run.</p>
    </body>
    </html>
    """.format()
    if success_flag == 1:
        msg['Subject'] = f"Success : EDW Audit Report for {date1} on {env_val}"
    elif success_flag == 0:
        msg['Subject'] = f"Alert : EDW Audit Report for {date1} on {env_val}"
        msg['X-Priority'] = '2'

    msg['From'] = smtp_from
    mime_body = MIMEText(smtp_body, 'html')
    msg.attach(mime_body)
    textStream = StringIO()
    audit_data.to_csv(textStream, index=False)
    msg.attach(MIMEApplication(textStream.getvalue(), Name=filename))

    # send mail and close smtplib object connection
    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


def get_data():
    # To Fetch Parameters
    audit_conn_params = ssm_get_audit_data()

    # Postgres Connection
    conn_args = dict(
        host=audit_conn_params['host'],
        database=audit_conn_params['database'],
        user=audit_conn_params['user'],
        password=audit_conn_params['password'],
        port='5432')
    conn = psycopg2.connect(**conn_args)
    audit_cur = conn.cursor()
    # query has the details of all table loaded into 'YARDI_DBO'
    # ,'YARDI_STAGING','EDW', 'EDW_STAGING','INVH_SALESFORCE' schemas
    audit_cur.execute('''SELECT t.table_name AS "TableName",
       t.schema_name as "SchemaName",
       MIN(job_status) AS "Status",
       recs_inserted AS "Records Inserted",
       ROUND(coalesce(s.records_inserted,0)) AS
        "Last 7 days avg. records inserted",
       recs_updated AS "Records Updated",
       TO_CHAR((EXTRACT(epoch FROM MAX(job_end_ts) -MIN(job_start_ts))
        || ' second')::INTERVAL,'HH24:MI:SS') AS "Table load Time",
       ROUND(EXTRACT(epoch FROM MAX(job_end_ts) -MIN(job_start_ts)))
        AS table_load_time_seconds,
       s.avg_table_load_time_seconds as avg_table_load_time_seconds,
       coalesce(s.avg_table_load_time,'0') AS
       "Last 7 days avg. table load time"
FROM (SELECT etlaudit.etl_job_status.*,
             ROW_NUMBER() OVER (PARTITION BY dag_id,task_id,table_name ORDER
              BY job_start_ts DESC) AS RANK
      FROM etlaudit.etl_job_status
      WHERE task_id NOT IN ('edw-replication-task') and case
      when schema_name = 'YARDI_DBO' and task_id = 'copy_data' then 1
      else 0 end = 0
      and schema_name IN ('YARDI_DBO','YARDI_STAGING','EDW',
      'EDW_STAGING','INVH_SALESFORCE')
      AND   dag_run_exec_date = (CURRENT_DATE)::DATE) t
  LEFT JOIN (SELECT table_name,schema_name ,
               TO_CHAR((EXTRACT(epoch FROM TO_TIMESTAMP(AVG(EXTRACT(epoch
                FROM dag_end_time))) - TO_TIMESTAMP(AVG(EXTRACT(epoch FROM
                 dag_start_time)))) || ' second')::INTERVAL,'HH24:MI:SS')
                  AS avg_table_load_time,
               ROUND(EXTRACT(epoch FROM TO_TIMESTAMP(AVG(EXTRACT(epoch FROM
                dag_end_time))) - TO_TIMESTAMP(AVG(EXTRACT(epoch FROM
                 dag_start_time))))) AS avg_table_load_time_seconds,
               AVG(records_inserted) AS records_inserted
        FROM (SELECT table_name,schema_name,
       dag_run_exec_date,
       MAX(job_end_ts) AS dag_end_time,
       MIN(job_start_ts) AS dag_start_time,
       SUM(recs_inserted) AS records_inserted
FROM etlaudit.etl_job_status
WHERE dag_run_exec_date <= (CURRENT_DATE-INTERVAL '1 day')::DATE
AND   dag_run_exec_date >= (CURRENT_DATE-INTERVAL '7 day')::DATE
AND   schema_name IN ('YARDI_DBO','YARDI_STAGING','EDW','EDW_DBO_REPLICA',
'EDW_STAGING','INVH_SALESFORCE')
GROUP BY table_name,schema_name,
         dag_run_exec_date
) a
        GROUP BY table_name,schema_name) s ON t.table_name = s.table_name
        and t.schema_name = s.schema_name
WHERE RANK = 1
GROUP BY t.table_name,
       t.schema_name,
         recs_inserted,
         records_inserted,
         recs_updated,s.avg_table_load_time_seconds , s.avg_table_load_time
''')
    # columns =[i[0] for i in audit_cur.description]
    audit_data = DataFrame(audit_cur.fetchall(), columns=[
        i[0] for i in audit_cur.description])
# Query to check the success of table loads
    audit_cur.execute(''' SELECT COUNT(1) AS "Total",
       SUM(counts) AS "Success"
FROM (SELECT dag_id,
             CASE
               WHEN Min(job_status) = 'SUCCESS' THEN 1
               ELSE 0
             END COUNTS
      FROM (SELECT etlaudit.etl_job_status.*,
                   ROW_NUMBER() OVER (PARTITION BY dag_id,task_id,table_name
                   ORDER BY job_start_ts DESC) AS RANK
            FROM etlaudit.etl_job_status
            WHERE dag_run_exec_date = (CURRENT_DATE)::DATE
            and schema_name IN ('YARDI_DBO','YARDI_STAGING','EDW',
            'EDW_STAGING','INVH_SALESFORCE')
            and case when schema_name = 'YARDI_DBO' and task_id = 'copy_data'
            then 1 else 0 end = 0
            ) t
      WHERE RANK = 1
      GROUP BY dag_id) a
    ''')
    df1 = DataFrame(audit_cur.fetchall(), columns=[
                    i[0] for i in audit_cur.description])
    success_flag = np.where((df1['Total'][0] == df1['Success'][0]), 1, 0)

    if (audit_data.size != 0):
        send_email(audit_data,
                   success_flag)
    else:
        logging.info("No Audit Data Available.")


audit_email = PythonOperator(
    task_id='daily_audit_email',
    python_callable=get_data,
    provide_context=True,
    dag=dag
)

audit_email
