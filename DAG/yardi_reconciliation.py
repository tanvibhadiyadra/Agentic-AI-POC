from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from custom.common.email_alert import email_alert
from datetime import datetime
import boto3
import pandas as pd
from airflow.configuration import conf
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import smtplib
import json
import logging
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from custom.common.aws_utility import aws_utility
import pendulum


default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 1
}

dag = DAG(
    'yardi-reconciliation',
    default_args=default_args,
    catchup=False,
    schedule_interval={
        'prod': '30 06 * * *',
        'qa': '00 08 * * *'}.get(Variable.get("env").lower(), '00 09 * * *'),
    max_active_runs=1,
    on_failure_callback=email_alert
)


def get_snowflake_info(ssm_client):
    # get snowflake connection details
    env_value = Variable.get("env")
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    env_var = {
        "env": env_value,
        "snf_account": ssm_params.get('/users/snowflake/account'),
        "snf_user": ssm_params.get('/users/snowflake/account/user')
    }
    if (env_value == 'qa'):
        env_var['database'] = 'QA_AUDIT'
        env_var['database_audit'] = 'QA_AUDIT'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_AUDIT'
        env_var['database_audit'] = 'PROD_AUDIT'
    else:
        env_var['database'] = 'DEV_AUDIT'
        env_var['database_audit'] = 'DEV_AUDIT'
    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"

    env_var['schema'] = 'RECONCILIATION'
    return env_var


def set_connection_to_snowflake(sf_secret):
    # get the snowflake cursor
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role'],
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def load_data_to_snowflake_stg():
    # copy the reconciled data from s3 to master reconciliation table using the reconcilation stage
    try:
        current_date = (datetime.now()).strftime('%Y-%m-%d')
        file_name = f'reconciliation_{current_date}.csv'
        session = boto3.session.Session()
        client = session.client('ssm', region_name='us-east-1')
        sf_secret = get_snowflake_info(client)
        cursor = set_connection_to_snowflake(sf_secret)
        env_value = Variable.get("env")
        s = snowflake_audit()
        task_id = 'load_data_to_snowflake'
        s.start_audit(cursor, 'yardi_reconciliation', 'RECONCILIATION', dag.dag_id, task_id)
        copy_query = f'''COPY INTO {env_value}_AUDIT.RECONCILIATION.MASTER_RECONCILIATION_TABLE FROM '@{env_value}_AUDIT.RECONCILIATION.RECONCILIATION/yardi/{current_date}/{file_name}'
                FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = ',' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"'); '''
        cursor.execute(copy_query)
        res = cursor.fetchall()
        s.end_success_audit(res)
        cursor.close()
    except Exception as err:
        s.end_failure_audit(err)
        raise (err)


def get_reconciliation_results(target):
    # get the reconciled data from snowflake
    try:
        session = boto3.session.Session()
        client = session.client('ssm', region_name='us-east-1')
        sf_secret = get_snowflake_info(client)
        cursor = set_connection_to_snowflake(sf_secret)
        env_value = Variable.get("env")
        command = f'''WITH ranked_data AS (
                    SELECT OBJECT_NAME,
                           RECORD_COUNT_CHECK,
                           SUM_CHECK,
                           LAST_SYNC_DATE,
                           ANOMALY_STATUS,
                           ROW_NUMBER() OVER (PARTITION BY OBJECT_NAME ORDER BY reconciled_timestamp DESC) AS rn
                    FROM   {env_value}_audit.reconciliation.MASTER_RECONCILIATION_TABLE
                    WHERE  reconciled_timestamp::DATE = CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::DATE AND target = '{target}'
                )
                SELECT OBJECT_NAME,
                       RECORD_COUNT_CHECK,
                       SUM_CHECK,
                       LAST_SYNC_DATE,
                       ANOMALY_STATUS
                FROM   ranked_data
                WHERE  rn = 1;'''
        cursor.execute(command)
        res = cursor.fetchall()
        cursor.close()
        reconiliation_df = pd.DataFrame(res, columns=['OBJECT_NAME', 'RECORD_COUNT_CHECK', 'SUM_CHECK', 'LAST_SYNC_DATE', 'ANOMALY_STATUS'])

    except Exception as err:
        raise (err)

    return reconiliation_df


def get_list_of_tables_from_json(env_value):
    s3 = boto3.client('s3')
    account_id = Variable.get("account_id")
    bucket_name = f'datalake-jobs-code-{env_value}-us-east-1-{account_id}-invh'
    object_key = 'dna-datalake-glue/reconciliation/yardi_reconciliation_tables_config_file.json'

    obj = s3.get_object(Bucket=bucket_name, Key=object_key)
    list_of_tables = json.loads(obj['Body'].read())
    return list_of_tables


def format_reconciliation_df(df, status):
    # convert the reconciled data into the required html format
    rows = []
    # matched_rows = []
    current_date = (datetime.now()).strftime('%Y-%m-%d')
    env_value = Variable.get("env")
    table_config = get_list_of_tables_from_json(env_value)
    table_frequency_map = {}
    for table_name, checks_config in table_config.items():
        frequency = checks_config.get('frequency')
        if frequency:  # optional: skip if frequency is None or missing
            table_frequency_map[table_name] = frequency

    for _, row in df.iterrows():
        obj_name = row['OBJECT_NAME']
        anamoly_status = row['ANOMALY_STATUS']
        for check_col in ['RECORD_COUNT_CHECK', 'SUM_CHECK']:
            value = row[check_col]
            if not value:
                continue

            if check_col in ['RECORD_COUNT_CHECK', 'SUM_CHECK']:
                check_data = json.loads(value)

                if 'difference_percent' in check_data:
                    rows.append({
                        "object": obj_name,
                        "check_type": check_col.replace("_CHECK", "").replace("_", " ").title(),
                        "field": "-",
                        "source_count": check_data.get("source_record_count"),
                        "target_count": check_data.get("target_record_count"),
                        "difference": round(check_data['difference'], 2),
                        "count_difference": check_data['difference_percent'],
                        "full_load_frequency": table_frequency_map.get(obj_name),
                        "anamoly_status": anamoly_status
                    })
                else:
                    for key, nested in check_data.items():

                        if 'difference_percent' in nested:
                            if nested.get("difference_percent") > 1:
                                anamoly = 'WARNING'
                            else:
                                anamoly = 'INFO'
                            rows.append({
                                "object": obj_name,
                                "check_type": check_col.replace("_CHECK", "").replace("_", " ").title(),
                                "field": key,
                                "source_count": nested.get("source"),
                                "target_count": nested.get("target"),
                                "difference": round(nested.get("difference"), 2),
                                "count_difference": nested.get("difference_percent"),
                                "full_load_frequency": table_frequency_map.get(obj_name),
                                "anamoly_status": anamoly
                            })

    # Build HTML table
    filtered_rows = [r for r in rows if r['anamoly_status'] == status]
    if not filtered_rows:
        return f"<p> There are no {status} - level anamolies on {current_date}.</p>"

    format_html = """
    <table>
        <tr>
            <th>Object</th>
            <th>Check Type</th>
            <th>Field</th>
            <th>Source Value</th>
            <th>Target Value</th>
            <th>Difference</th>
            <th>Count Difference %</th>
        </tr>
    """
    for r in sorted(filtered_rows, key=lambda x: (x['object'], x['check_type'])):
        format_html += f"""
        <tr>
            <td>{r['object']}</td>
            <td>{r['check_type']}</td>
            <td>{r['field']}</td>
            <td>{r['source_count']}</td>
            <td>{r['target_count']}</td>
            <td>{r['difference']}</td>
            <td>{r['count_difference']}</td>
        </tr>
        """
    format_html += "</table>"
    return format_html


def email_alert_yardi_dbo():
    # Generate the email and send it to required recipients
    target = 'SNOWFLAKE_YARDI_DBO'
    df = get_reconciliation_results(target)
    info_html = format_reconciliation_df(df, "INFO")
    warning_html = format_reconciliation_df(df, "WARNING")
    current_date = (datetime.now()).strftime('%Y-%m-%d')

    Alert_To = []
    auxiliaryList = Variable.get("reconcili_alerts_list", deserialize_json=True)
    for key in auxiliaryList.keys():
        Alert_To.append(auxiliaryList[key])

    try:
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        msg1 = MIMEMultipart()
        obj = get_smtp_obj()
        body_sections = []
        body_sections.append(f"<h2>Yardi DBO Reconciliation Results on {current_date}</h2>")
        if warning_html.strip() and "<tr" in warning_html:
            body_sections.append("""
                <h3>Warning-Level Anomalies</h3>
                <p>The following table indicates the records where the difference percent between source and target is greater than 1%.
                These discrepancies may indicate potential data inconsistencies. Please investigate and address as necessary to maintain data integrity.</p>
            """)
            body_sections.append(f"<div class='table-container'>{warning_html}</div><br><br>")
        else:
            body_sections.append(f"""
                <h3>Warning-Level Anomalies</h3>
                <p>No Warning-Level Anomalies on {current_date}.</p>
            """)

        if info_html.strip() and "<tr" in info_html:
            body_sections.append("""
                <h3>Informational Anomalies</h3>
                <p>The following table indicates the records where the difference percent between source and target is less than 1%.
                These are minor discrepancies identified during the reconciliation process.</p>
            """)
            body_sections.append(f"<div class='table-container'>{info_html}</div><br><br>")
        else:
            body_sections.append(f"""
                <h3>Informational Anomalies</h3>
                <p>No Informational Anomalies on {current_date}.</p>
            """)

        smtp_body = f"""\
            <html>
            <head>
            <style>
                table {{
                    border-collapse: collapse;
                    width: 100%;
                    table-layout: auto;
                    font-family: Arial, sans-serif;
                    font-size: 13px;
                }}

                th, td {{
                    border: 1px solid #ddd;
                    padding: 8px;
                    text-align: left;
                    word-wrap: break-word;
                    max-width: 150px;
                }}

                th:last-child, td:last-child {{
                    min-width: 110px;
                    max-width: 130px;
                    white-space: nowrap;
                }}

                th {{
                    background-color: #f2f2f2;
                    font-weight: bold;
                }}

                h3 {{
                    font-family: Arial, sans-serif;
                    color: #333;
                }}

                .table-container {{
                    overflow-x: auto;
                    width: 100%;
                }}
            </style>
            </head>
            <body>
                {"".join(body_sections)}
            </body>
            </html>
            """

        email_subject = "Yardi DBO Reconciliation Report"
        msg1['Subject'] = email_subject
        msg1['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg1.attach(mime_body)
        obj.sendmail(to_addrs=Alert_To, from_addr=smtp_from, msg=msg1.as_string())
        obj.quit()
    except Exception as err:
        logging.info(err)


def email_alert_yardi_replicate():
    target = 'SNOWFLAKE_YARDI_REPLICATE'
    # Generate the email and send it to required recipients
    df = get_reconciliation_results(target)
    info_html = format_reconciliation_df(df, "INFO")
    warning_html = format_reconciliation_df(df, "WARNING")
    current_date = (datetime.now()).strftime('%Y-%m-%d')

    Alert_To = []
    auxiliaryList = Variable.get("reconcili_alerts_list", deserialize_json=True)
    for key in auxiliaryList.keys():
        Alert_To.append(auxiliaryList[key])

    try:
        body_sections = []
        body_sections.append(f"<h2>Yardi Replicate Reconciliation Results on {current_date}</h2>")

        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        msg1 = MIMEMultipart()
        obj = get_smtp_obj()

        if warning_html.strip() and "<tr" in warning_html:
            body_sections.append("""
                <h3>Warning-Level Anomalies</h3>
                <p>The following table indicates the records where the difference percent between source and target is greater than 1%.
                These discrepancies may indicate potential data inconsistencies. Please investigate and address as necessary to maintain data integrity.</p>
            """)
            body_sections.append(f"<div class='table-container'>{warning_html}</div><br><br>")
        else:
            body_sections.append(f"""
                <h3>Warning-Level Anomalies</h3>
                <p>No Warning-Level Anomalies on {current_date}.</p>
            """)

        if info_html.strip() and "<tr" in info_html:
            body_sections.append("""
                <h3>Informational Anomalies</h3>
                <p>The following table indicates the records where the difference percent between source and target is less than 1%.
                These are minor discrepancies identified during the reconciliation process.</p>
            """)
            body_sections.append(f"<div class='table-container'>{info_html}</div><br><br>")
        else:
            body_sections.append(f"""
                <h3>Informational Anomalies</h3>
                <p>No Informational Anomalies on {current_date}.</p>
            """)

        smtp_body = f"""\
            <html>
            <head>
            <style>
                table {{
                    border-collapse: collapse;
                    width: 100%;
                    table-layout: auto;
                    font-family: Arial, sans-serif;
                    font-size: 13px;
                }}

                th, td {{
                    border: 1px solid #ddd;
                    padding: 8px;
                    text-align: left;
                    word-wrap: break-word;
                    max-width: 150px;
                }}

                th:last-child, td:last-child {{
                    min-width: 110px;
                    max-width: 130px;
                    white-space: nowrap;
                }}

                th {{
                    background-color: #f2f2f2;
                    font-weight: bold;
                }}

                h3 {{
                    font-family: Arial, sans-serif;
                    color: #333;
                }}

                .table-container {{
                    overflow-x: auto;
                    width: 100%;
                }}
            </style>
            </head>
            <body>
                {"".join(body_sections)}
            </body>
            </html>
            """

        email_subject = "Yardi Replicate Reconciliation Report"
        msg1['Subject'] = email_subject
        msg1['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg1.attach(mime_body)
        obj.sendmail(to_addrs=Alert_To, from_addr=smtp_from, msg=msg1.as_string())
        obj.quit()
    except Exception as err:
        logging.info(err)


reconciliation_glue_job_task = GlueJobOperator(
    task_id='reconciliation_glue_job_task',
    job_name=f"yardi-reconciliation-{Variable.get('env')}-invh",
    dag=dag
)

load_data_into_snowflake = PythonOperator(
    task_id='load_data_to_snowflake',
    python_callable=load_data_to_snowflake_stg,
    provide_context=True,
    dag=dag
)

email_alert_yardi_dbo_task = PythonOperator(
    task_id='email_alert_yardi_dbo_task',
    python_callable=email_alert_yardi_dbo,
    provide_context=True,
    dag=dag
)

email_alert_yardi_replicate_task = PythonOperator(
    task_id='email_alert_yardi_replicate_task',
    python_callable=email_alert_yardi_replicate,
    provide_context=True,
    dag=dag
)

reconciliation_glue_job_task >> load_data_into_snowflake >> email_alert_yardi_dbo_task >> email_alert_yardi_replicate_task
