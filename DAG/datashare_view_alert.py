from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
from airflow.configuration import conf
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from custom.common.email_alert import email_alert
import smtplib
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.operators.dummy_operator import DummyOperator
from datetime import timedelta
import boto3
import pandas as pd
from io import BytesIO
from airflow.models import Variable


default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'datashare-view-alert',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


def get_snowflake_info(ssm_client):
    env_value = Variable.get("env")
    snf_acc_param = ssm_client.get_parameter(
        Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    snf_user_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')

    snf_key_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'
    # env_var['warehouse'] = 'INVH_ANALYTICS_WAREHOUSE'
    env_var['schema'] = 'INVH_SALESFORCE'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"
    return env_var


def set_connection_to_snowflake():

    session = boto3.session.Session()
    client = session.client("ssm", region_name="us-east-1")
    sf_secret = get_snowflake_info(client)
    # env_param = client.get_parameter(Name="env", WithDecryption=True)
    # env_value = env_param.get("Parameter").get("Value")

    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret["role"],
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


def data_integrity_monitoring():
    s3 = boto3.client('s3')
    env = Variable.get("env")
    account_id = Variable.get("account_id")
    response = s3.get_object(Bucket=f'datalake-jobs-code-{env}-us-east-1-{account_id}-invh', Key='dna-datalake-airflow/dag/Datashare_views.csv')
    file_content = response['Body'].read()
    df = pd.read_csv(BytesIO(file_content), header=None)
    filtered_df = df[df[0] == 'VIEW']
    views_name = filtered_df[2].tolist()
    cursor = set_connection_to_snowflake()
    error_views = []
    for view in views_name:
        query = f"""
            explain using json select * from {view};
        """
        try:
            cursor.execute(query)
        except Exception:
            error_views.append(view)
    cursor.close()
    return error_views


def grant_validation():
    env = Variable.get("env")
    cursor = set_connection_to_snowflake()
    s3 = boto3.client('s3')
    account_id = Variable.get("account_id")
    file_content = s3.get_object(Bucket=f'datalake-jobs-code-{env}-us-east-1-{account_id}-invh', Key='dna-datalake-airflow/dag/Datashare_views.csv')['Body'].read()
    df = pd.read_csv(BytesIO(file_content), header=None)
    view_df = df[df[0] == 'VIEW']
    schema_df = df[df[0] == 'SCHEMA']
    db_df = df[df[0] == 'DATABASE']
    view_names = view_df[2].tolist()
    schema_names = schema_df[2].tolist()
    db_names = db_df[2].tolist()
    datashare_code = df[1].unique()
    code = datashare_code.tolist()
    error_views = []
    df.columns = ['Object_Type', 'Object_code', 'Object_Name']
    for view in view_names:
        try:
            query = f"""
            show grants on view {view}
            """
            cursor.execute(query)
            res = cursor.fetchall()
            share_found = False
            for i in res:
                if i[4] == 'SHARE' and i[5] in code:
                    share_found = True
                    break
            if share_found is False:
                error_views.append(view)
        except Exception as e:
            print(e)

    for schema in schema_names:
        try:
            query = f"""
            show grants on schema {schema}
            """
            cursor.execute(query)
            res = cursor.fetchall()
            share_found = False
            for i in res:
                if i[4] == 'SHARE' and i[5] in code:
                    share_found = True
                    break
            if share_found is False:
                error_views.append(schema)
        except Exception as e:
            print(e)

    for db in db_names:
        try:
            query = f"""
            show grants on database {db}
            """
            cursor.execute(query)
            res = cursor.fetchall()
            share_found = False
            for i in res:
                if i[4] == 'SHARE' and i[5] in code:
                    share_found = True
                    break
            if share_found is False:
                error_views.append(db)
        except Exception as e:
            print(e)

    cursor.close()
    return error_views


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def Email_Alert():
    Data_Integrity_Error_Views = data_integrity_monitoring()
    Grant_Error_Views = grant_validation()
    Alert_To = []
    auxiliaryList = Variable.get(
        "Datashare_alert_mail_recipients", deserialize_json=True)
    for key in auxiliaryList.keys():
        Alert_To.append(auxiliaryList[key])

    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    if len(Data_Integrity_Error_Views) > 0:
        msg1 = MIMEMultipart()
        obj = get_smtp_obj()
        email_body = f"""
        <html>
             <body>
             <p>Hi Team, </p>
            <p>We have encountered changes in the underlying base table deinitions for the following views in the pathway datashare and the views are failing
            </p><p> {Data_Integrity_Error_Views}</p>
             </body>
         </html>
           """
        email_subject = "Data Integrity Monitoring Alert in Pathway Datashare"
        msg1['Subject'] = email_subject
        msg1['From'] = smtp_from
        mime_body = MIMEText(email_body, 'html')
        msg1.attach(mime_body)
        obj.sendmail(to_addrs=Alert_To, from_addr=smtp_from, msg=msg1.as_string())
        obj.quit()

    if len(Grant_Error_Views) > 0:
        msg2 = MIMEMultipart()
        obj = get_smtp_obj()
        email_body_1 = f"""
        <html>
             <body>
             <p>Hi Team, </p>
            <p>We are missing a Grant permission for the following objects in the pathway datashare
            </p><p> {Grant_Error_Views}</p>
             </body>
         </html>
           """
        email_subject_1 = "Missing Grant Privileges in Pathway Datashare"
        msg2['Subject'] = email_subject_1
        msg2['From'] = smtp_from
        mime_body_1 = MIMEText(email_body_1, 'html')
        msg2.attach(mime_body_1)
        obj.sendmail(to_addrs=Alert_To, from_addr=smtp_from, msg=msg2.as_string())
        obj.quit()


email_trigger = PythonOperator(
    task_id='email_trigger',
    python_callable=Email_Alert, dag=dag,
    provide_context=True
)


start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)

start >> email_trigger >> end
