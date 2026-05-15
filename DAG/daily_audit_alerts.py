import logging
import smtplib
from datetime import date, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import boto3
import numpy as np
import pandas as pd
import psycopg2
from airflow import DAG
from airflow.configuration import conf
from airflow.models.dagbag import DagBag
from airflow.operators.python_operator import PythonOperator
from custom.common.email_alert import email_alert
from pandas import DataFrame
from custom.common.snowflake_utility import get_snowflake_engine
from airflow.utils.db import provide_session
from airflow.models import Variable
from custom.common.aws_utility import aws_utility
import pendulum
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 5, 24, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    'daily-audit-report',
    default_args=default_args,
    catchup=False,
    schedule_interval='30 7 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=60)
)


def ssm_get_audit_data():
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/governance_rds/')
    rds_host_value = ssm_params.get('/users/governance_rds/endpoint')
    rds_user_value = ssm_params.get('/users/governance_rds/user')
    rds_pw_value = ssm_params.get('/users/governance_rds/password')

    rds_database_value = 'warehouse'

    conn_params = {'host': rds_host_value, 'database': rds_database_value,
                   'user': rds_user_value, 'password': rds_pw_value}

    return conn_params


# get boto3 client for required service
def _get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    client = _get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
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


# get snowflake connection params
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')
    logging.info('Getting env info')
    env_value = Variable.get("env")
    logging.info('Getting snowflake variables')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    env_var = {
        'env': env_value,
        'snf_account': ssm_params.get('/users/snowflake/account'),
        'snf_user': ssm_params.get('/users/snowflake/account/user')
    }

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    env_var['database'] = 'SNOWFLAKE'
    env_var['schema'] = 'ACCOUNT_USAGE'
    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"
    return env_var


def get_snf_usage():
    yes = date.today()
    sf_secret = get_snowflake_info()
    credit_usage_sql = '''
     Select a.WAREHOUSE_NAME,
        SUM(a.Credit_Usage) Credit_Usage,
        SUM(a.Avg_Credit_Usage) Avg_Credit_Usage
        from
        (Select WAREHOUSE_NAME,
                ROUND(sum(credits_used), 2) Credit_Usage,
                0 Avg_Credit_Usage
            from "SNOWFLAKE"."ACCOUNT_USAGE"."WAREHOUSE_METERING_HISTORY"
            where
            Cast(START_TIME as date) = Cast(CURRENT_DATE as date)
            group by 1
            UNION ALL
            Select WAREHOUSE_NAME,
                0 Credit_Usage,
                ROUND(sum(credits_used) / 7, 2) Avg_Credit_Usage
            from "SNOWFLAKE"."ACCOUNT_USAGE"."WAREHOUSE_METERING_HISTORY"
            where
            Cast(START_TIME as date) >= Cast(CURRENT_DATE -
            INTERVAL '7 day' as date)
            and Cast(START_TIME as date) < Cast(CURRENT_DATE as date)
            group by 1
        ) a
    group by a.WAREHOUSE_NAME;
    '''
    # env_param = client.get_parameter(Name="env", WithDecryption=True)
    # env_value = env_param.get("Parameter").get("Value")

    engine = get_snowflake_engine({
        "snowflake_user": sf_secret["snf_user"],
        "account": sf_secret["snf_account"],
        "warehouse": sf_secret["warehouse"],
        "database": sf_secret["database"],
        "schema": sf_secret["schema"],
        "snowflake_role": sf_secret["role"]
    })
    connection = engine.connect()
    audit_data = pd.read_sql(credit_usage_sql, connection)

    audit_data.columns = ['Warehouse',
                          f'Credit usuage for {yes}',
                          'Last 7 days avg. credit usage']
    # df1 = audit_data.style.set_properties(
    #     **{'text-align': 'left', 'border': '1.3px solid black'})
    # df2 = df1.hide()
    # df3 = df2.format(precision=2)
    # df3.set_table_styles([{'selector': 'th', 'props': [
    #                     ('font-size', '10pt'), ('border-style', 'solid'),
    #                     ('border-width', '1px')]}])
    df1 = audit_data.style.set_table_attributes('border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; font-family: Arial, sans-serif;"')
    df2 = df1.format(precision=2)
    df3 = df2.to_html()
    connection.close()
    engine.dispose()
    return df3


def send_email(audit_data, tasks_summary_final_style, snf_usage, success_flag):

    # yesterday date
    yes = date.today()

    obj = _get_smtp_obj()
    env = _get_ssm_value('env')
    ALERT_TO = _get_ssm_value('/apps/airflow/alert_recipient')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    environment = env.upper()
    # create MIME object
    msg = MIMEMultipart('alternative')

    smtp_body = f"""
    <html>
    <head></head>
    <body>
      <h3>Audit Report</h3>
      {audit_data}<br><br>
      <h3>Active DAGs and audit framework integration info</h3>
      {tasks_summary_final_style}<br><br>
      <h3>Snowflake Usage</h3>
      {snf_usage}
    </body>
    </html>
    """
    if success_flag == 1:
        msg['Subject'] = f"Success : Audit Report for {yes} on {environment}"
    elif success_flag == 0:
        msg['Subject'] = f"Alert : Audit Report for {yes} on {environment}"
        msg['X-Priority'] = '2'

    msg['From'] = smtp_from
    mime_body = MIMEText(smtp_body, 'html')
    msg.attach(mime_body)

    # send mail and close smtplib object connection
    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


def select_col(x):
    c1 = 'background-color: #F5B7B1'
    c2 = 'border: 1.3px solid black'
    # compare columns
    dummy_dataframe = x.copy(deep=True)
    dummy_dataframe['Last 7 days avg. records inserted'] = dummy_dataframe['Last 7 days avg. records inserted'].replace(0, 1.0)  # noqa
    dummy_dataframe['avg_dag_run_time_seconds'] = dummy_dataframe['avg_dag_run_time_seconds'].replace(0, 1.0)  # noqa

    mask1 = (dummy_dataframe['Records Inserted'].astype(float) /
             dummy_dataframe['Last 7 days avg. records inserted'].astype(float) <
             1.2) & (dummy_dataframe['Records Inserted'].astype(float) /
                     dummy_dataframe['Last 7 days avg. records inserted'].astype(float) >
                     0.8)
    mask2 = (dummy_dataframe['dag_run_time_seconds'].astype(float) /
             dummy_dataframe['avg_dag_run_time_seconds'].astype(float) <
             1.2) & (dummy_dataframe['dag_run_time_seconds'].astype(float) /
                     dummy_dataframe['avg_dag_run_time_seconds'].astype(float) >
                     0.8)
    # DataFrame with same index and columns names as original filled empty
    # strings
    df1 = pd.DataFrame(c2, index=x.index,
                       columns=x.columns)

    # df1.style.table_styles({'border': '1.3px solid black'})
    # modify values of df1 column by boolean mask
    df1.loc[~mask1, 'Records Inserted'] = c1
    df1.loc[~mask1, 'Last 7 days avg. records inserted'] = c1
    df1.loc[~mask2, 'Dag Run Time'] = c1
    df1.loc[~mask2, 'Last 7 days avg. dag run time'] = c1

    return df1


@provide_session
def tasks_list(session=None):
    total_tasks = []
    operators = ['DummyOperator', 'EcsRunTaskOperator', 'BashOperator']
    dagbag = DagBag()
    for dag_id, dag in dagbag.dags.items():
        if dag and not dag.is_paused and dag_id not in ('daily-audit-report', 'dbt_daily_audit'):
            for task_id, task in dag.task_dict.items():
                task_obj_name = task.__class__.__name__
                if task_obj_name not in operators:
                    total_tasks.append({'dag_id': dag_id, 'task_id': task_id})
    df_total_tasks = pd.DataFrame(total_tasks)
    logging.info(df_total_tasks)
    return df_total_tasks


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

    audit_cur.execute('''SELECT t.dag_id AS "Dag ID",
        MIN(job_status) AS "Status",
        COUNT(DISTINCT task_id) AS "Number of Tasks",
        COUNT(DISTINCT table_name) AS "Tables Effected",
        SUM(recs_inserted) AS "Records Inserted",
        ROUND(COALESCE(s.records_inserted,0)) AS
            "Last 7 days avg. records inserted",
        SUM(recs_updated) AS "Records Updated",
        COALESCE(TO_CHAR((EXTRACT(epoch FROM MAX(job_end_ts) - MIN(job_start_ts))
            || ' second')::INTERVAL,'HH24:MI:SS'), '00:00:00') AS "Dag Run Time",
        COALESCE(ROUND(EXTRACT(epoch FROM MAX(job_end_ts) - MIN(job_start_ts))), 0)
            AS dag_run_time_seconds,
        COALESCE(s.avg_dag_run_time_seconds, 0) as avg_dag_run_time_seconds,
        coalesce(s.avg_dag_run_time,'0') AS "Last 7 days avg. dag run time"
        FROM (SELECT etlaudit.etl_job_status.*
        FROM etlaudit.etl_job_status
        WHERE task_id NOT IN ('edw-replication-task')
        AND   dag_run_exec_date = (CURRENT_DATE-INTERVAL '0 day')::DATE) t
        LEFT JOIN (SELECT S1.dag_id,
            COALESCE(TO_CHAR(AVG(S1.dag_run_time), 'HH24:MI:SS'),'00:00:00') AS avg_dag_run_time,
            COALESCE(ROUND(EXTRACT(epoch FROM AVG(S1.dag_run_time))),0) AS avg_dag_run_time_seconds,
            AVG(S1.records_inserted) AS records_inserted
        FROM (SELECT S2.*, end_time_utc-start_time_utc AS dag_run_time
        FROM (SELECT dag_id, dag_run_exec_date,
        MIN(job_start_ts) AS start_time_utc,
        MAX(job_end_ts) AS end_time_utc,
        SUM(recs_inserted) AS records_inserted
        FROM etlaudit.etl_job_status
        WHERE dag_run_exec_date <= (CURRENT_DATE-INTERVAL '1 day')::DATE AND dag_run_exec_date >= (CURRENT_DATE-INTERVAL '7 day')::DATE
        GROUP BY dag_id, dag_run_exec_date)S2)S1
        GROUP BY S1.dag_id)s ON t.dag_id = s.dag_id
        GROUP BY t.dag_id,
                    s.avg_dag_run_time,
                    s.records_inserted,
                    s.avg_dag_run_time_seconds;
''')
    # columns =[i[0] for i in audit_cur.description]
    audit_data = DataFrame(audit_cur.fetchall(), columns=[
        i[0] for i in audit_cur.description])

    audit_cur.execute('''SELECT COUNT(1) AS "Total",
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
            WHERE dag_run_exec_date = (CURRENT_DATE-INTERVAL '0 day')::DATE) t
      WHERE RANK = 1
      GROUP BY dag_id) a
    ''')
    df1 = DataFrame(audit_cur.fetchall(), columns=[
                    i[0] for i in audit_cur.description])
    success_flag = np.where((df1['Total'][0] == df1['Success'][0]), 1, 0)

    audit_cur.execute('''SELECT dag_id,
       task_id
FROM etlaudit.etl_job_status
GROUP BY dag_id,
         task_id''')
    audit_tasks = DataFrame(audit_cur.fetchall(), columns=[
        i[0] for i in audit_cur.description],)

    for i in range(len(audit_data)):
        if (((audit_data['Records Inserted'][i] <=
                (float(1.2) *
                 float(audit_data['Last 7 days avg. records inserted'][i]))) and
                (audit_data['Records Inserted'][i] >=
                 (float(0.8) *
                  float(audit_data['Last 7 days avg. records inserted'][i])
                  ))) or
                ((audit_data['dag_run_time_seconds'][i] <=
                  (float(1.2) *
                      float(audit_data['avg_dag_run_time_seconds'][i]))) and
                    (audit_data['dag_run_time_seconds'][i] >=
                     (float(0.8) *
                      float(audit_data['avg_dag_run_time_seconds'][i]))))):
            success_flag = 0

    df1 = audit_data.style.apply(select_col, axis=None)
    styled_df = audit_data.style.apply(select_col, axis=None).set_table_attributes('border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; font-family: Arial, sans-serif;"')
    styled_df = styled_df.hide(['dag_run_time_seconds', 'avg_dag_run_time_seconds'], axis=1)
    styled_html = styled_df.to_html()
    audit_report = df1.hide(['dag_run_time_seconds',
                            'avg_dag_run_time_seconds'], axis=1)
    audit_report.set_table_styles([{'selector': 'th', 'props': [
        ('font-size', '10pt'), ('border-style', 'solid'),
        ('border-width', '1px')]}])
    # tasks from Dagbag
    dagbag_tasks = tasks_list()
    # joining Dagbag tasks  and audit_table tasks
    audit_table_tasks = pd.merge(
        audit_tasks, dagbag_tasks, on=['dag_id', 'task_id'])
    # Count of Audit_table tasks
    tasks_count = audit_table_tasks['dag_id'].value_counts()
    audit_tasks_count = pd.DataFrame({'dag_id': tasks_count.index,
                                      'Audit_Tasks': tasks_count.values})
    # Count of Dagbag tasks
    task_count = dagbag_tasks['dag_id'].value_counts()
    dagbag_tasks_count = pd.DataFrame({'dag_id': task_count.index,
                                       'Total_Tasks': task_count.values})

    # Left joining Dag_bag and Audit_table on Dag_id
    tasks_summary = pd.merge(
        dagbag_tasks_count, audit_tasks_count, on='dag_id', how='left')
    tasks_summary['Audit_Tasks'] = tasks_summary['Audit_Tasks'].fillna(
        0).astype(int)
    tasks_summary['Non_Audit_Tasks'] = tasks_summary[
        'Total_Tasks'] - tasks_summary['Audit_Tasks']
    tasks_summary.rename(columns={'dag_id': 'Dag ID'}, inplace=True)

    # tasks_summary_int_style = tasks_summary.style.set_properties(
    #     **{'text-align': 'left', 'border': '1.3px solid black'})
    # tasks_summary_final_style = tasks_summary_int_style.hide()
    # tasks_summary_final_style.set_table_styles([{'selector': 'th', 'props': [
    #     ('font-size', '10pt'), ('border-style', 'solid'),
    #     ('border-width', '1px')]}])

    tasks_summary_final_style = tasks_summary.style.set_table_attributes('border="1" cellpadding="5" cellspacing="0" style="border-collapse: collapse; font-family: Arial, sans-serif;"')
    html_summary = tasks_summary_final_style.to_html()

    # def df_to_html(df):
    #     return df.to_html(index=False, escape=False, border=1, classes='styled-table')
    usage = get_snf_usage()
    # html_audit = df_to_html(ad)
    # html_summary = df_to_html(tasks_summary_final_style)
    # html_snowflake = df_to_html(snf_data_renamed)

    if (audit_data.size != 0):
        send_email(styled_html, html_summary, usage,
                   success_flag)
    else:
        logging.info("No Audit Data Available.")


dbt_daily_audit_dag = TriggerDagRunOperator(
    task_id='run_dbt_daily_audit_dag',
    trigger_dag_id='dbt_daily_audit',
    dag=dag,
    wait_for_completion=True
)

audit_email = PythonOperator(
    task_id='daily_audit_email',
    python_callable=get_data,
    provide_context=True,
    dag=dag
)

dbt_daily_audit_dag >> audit_email
