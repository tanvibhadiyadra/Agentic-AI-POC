from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from custom.common.email_alert import email_alert
from airflow.models import Variable
from email.mime.multipart import MIMEMultipart
from airflow.configuration import conf
from email.mime.text import MIMEText
import datetime
import pendulum
import logging
import smtplib
import boto3
import ast

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2025, 12, 15, tz="America/Chicago"),
    'provide_context': True,
    'retries': 3,
    'max_active_runs': 1,
}

dag = DAG(
    'pfad-workflow',
    default_args=default_args,
    catchup=True,
    schedule_interval='0 8 14 * *',  # At 08:00 on day-of-month 14
    on_failure_callback=email_alert,
    dagrun_timeout=datetime.timedelta(minutes=60)
)

env = Variable.get("env")


def _get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def get_snowflake_cursor(env):
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    logging.info('getting snowflake info')
    if env.upper() in ["DEV", "QA"]:
        snf_warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        snf_warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'

    snf_params = {
        'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
        'account': ssm_params.get('/users/snowflake/account'),
        'warehouse': snf_warehouse,
        'database': f"{env.upper()}_TZ",
        'schema': 'IMG_MAIN',
        'snowflake_role': f"SVC_{env.upper()}_ETL_ROLE"
    }
    connection = SnowflakeCursor(snf_params)
    logging.info('snowflake cursor created')
    return connection


def unload_data_from_snowflake(dataset):
    try:
        env = Variable.get("env")
        stage_path = f'@EDW.STG_ANAPLAN_BUDGET_INGESTION_STAGE_DNA/property_forecast_attributes/{pendulum.now("America/Chicago").date()}'
        # @EDW.STG_ANAPLAN_BUDGET_INGESTION_STAGE_DNA/property_forecast_attributes/2025-12-05/property_forecast_attributes.csv
        cursor = get_snowflake_cursor(env)
        filename = '/' + dataset.split('.')[-1].lower() + '.csv'
        copy_query = f"""
            COPY INTO {stage_path}{filename}
            FROM (SELECT * FROM {dataset.upper()})
            FILE_FORMAT = (
                TYPE = CSV
                FIELD_DELIMITER = ','
                NULL_IF = ()
                COMPRESSION = NONE
                FIELD_OPTIONALLY_ENCLOSED_BY = '"'
            )
            SINGLE = TRUE
            HEADER = TRUE
            MAX_FILE_SIZE = 536870912
            OVERWRITE = TRUE;
        """
        cursor.execute(copy_query)
        cursor.close()
        logging.info(f'data unloaded for {dataset.upper()}')
    except Exception as err:
        logging.info(err)
        raise (err)


def invoke_flow(args):
    dataset = args
    invoke_dataflow = PythonOperator(
        task_id=f"invoke_dataflow_{dataset.split('.')[-1].lower()}",
        python_callable=unload_data_from_snowflake,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag
    )

    return invoke_dataflow


def email_alert_generate():
    env = Variable.get("env").lower()
    files_dict = {}
    # get all objects of s3 location
    objects = boto3.client('s3').list_objects(Bucket='anaplan-data-and-analytics-' + env + '-invh', Prefix=f'budget/property_forecast_attributes/{pendulum.now("America/Chicago").date()}/')
    # loop to log metadata of files created
    try:
        for o in objects["Contents"]:
            file = {}
            if len(o['Key']) > 0 and o['Key'] != f'budget/property_forecast_attributes/{pendulum.now("America/Chicago").date()}/':
                file['status'] = 'is created'
                file['last_modified'] = o['LastModified']
                files_dict[o['Key']] = file
            else:
                logging.info("No objects found in the specified bucket or prefix.")
    except Exception as err:
        logging.info(err)
        raise (err)

    html_content = """
        <html>
            <head>
            <style>
                {
                    font-family: Arial, sans-serif;
                }
                table
                {
                    border-collapse: collapse;
                    width: 50%;
                }
                th, td
                {
                    border: 1px solid #dddddd;
                    text-align: left;
                    padding: 8px;
                }
                th
                {
                    background-color: #f2f2f2;
                }
                h1 {
                    color: #007BFF;
                }
                p {
                    font-size: 16px;
                }
            </style>
            </head>
            <body>
            <!--<h1>Property Forecast Attributes File Status ("""+env.upper()+""")</h1>-->
            <p> Hi, Please find below, the statuses of Property Forecast Attributes File after today's run.</p>
            <p>Property Forecast Attributes File status:</p>
            <table>
            <tr>
            <th>FileName</th>
            <th>Run status</th>
            <th>LastModifiedDate</th>
            <tr>
    """
    for key, value in files_dict.items():
        html_content += f" <tr>\n <td>{key}</td>\n <td>{value['status']}</td>\n <td>{value['last_modified']}</td>\n </tr>\n"

    html_content += """
    </table>
    </body>
        <p>Thank You</p>
    </html>
    """
    recipients = Variable.get("pfadEmailRecipients")
    recipients = ast.literal_eval(recipients)

    obj = _get_smtp_obj()
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    msg = MIMEMultipart('alternative')
    msg['Subject'] = 'PFAD Files Status ('+env.upper()+')'
    msg['From'] = smtp_from
    mime_body = MIMEText(html_content, 'html')
    msg.attach(mime_body)
    obj.sendmail(to_addrs=recipients, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


email_trigger = PythonOperator(
    task_id='email_trigger',
    python_callable=email_alert_generate,
    retries=1,
    provide_context=True,
    dag=dag
)
start = DummyOperator(task_id='start_load', dag=dag)

end = DummyOperator(task_id='end_load', dag=dag)

next_tasks = [invoke_flow(args) for args in ast.literal_eval(Variable.get("pfad_queries"))]

start >> next_tasks >> email_trigger >> end
