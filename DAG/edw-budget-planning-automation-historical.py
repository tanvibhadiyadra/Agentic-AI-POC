# Importing the modules required
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
import datetime
import boto3
import logging
from custom.common.email_alert import email_alert
from airflow.models import Variable
import ast
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from airflow.configuration import conf
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import pendulum

# DAG default arguments
default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 5, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 3,
    'max_active_runs': 1,
}


ld_dag = DAG(
    'edw-budget-planning-automation-historical',
    default_args=default_args,
    catchup=True,
    schedule_interval=None,
    on_failure_callback=email_alert,
    dagrun_timeout=datetime.timedelta(minutes=60)
)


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


def get_snowflake_cursor(env):
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    if env.upper() in ["DEV", "QA"]:
        snf_warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        snf_warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'
    snf_role = f"SVC_{env.upper()}_ETL_ROLE"

    # Establish connection to Snowflake
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': snf_warehouse,
              'database': f"{env.upper()}_TZ",
              'schema': 'EDW',
              'snowflake_role': snf_role
              }
    connection = SnowflakeCursor(params)
    return connection


def get_data_from_snowflake_view(dataset_id):

    try:
        env = Variable.get("env")
        stage_path = '@EDW.STG_ANAPLAN_BUDGET_INGESTION_STAGE_DNA/inbound_from_edw'
        connection = get_snowflake_cursor(env)
        filename = '/historical/' + dataset_id + '.csv'
        copy_query = f"""
        COPY INTO {stage_path}{filename}
        FROM (SELECT * FROM VW_ANAPLAN_{dataset_id.upper()})
        FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = ',' NULL_IF = ('''') EMPTY_FIELD_AS_NULL = FALSE COMPRESSION = NONE FIELD_OPTIONALLY_ENCLOSED_BY = '"')
        SINGLE = TRUE
        HEADER = TRUE
        MAX_FILE_SIZE = 5368709120
        OVERWRITE = TRUE;
        """
        connection.execute(copy_query)
        connection.close()

    except Exception as err:
        logging.info(err)
        raise (err)


def invoke_flow(args):
    dataset_id = args
    invoke_dataflow = PythonOperator(
        task_id=f"invoke_dataflow_{dataset_id}",
        python_callable=get_data_from_snowflake_view,
        provide_context=True,
        op_kwargs={"dataset_id": dataset_id},
        dag=ld_dag
    )

    return invoke_dataflow


def email_alert_generate():
    env = Variable.get("env").lower()
    time_treshold = datetime.datetime.strftime(datetime.datetime.today(), '%Y-%m-%d')
    file2_dict = {}
    objects = boto3.client('s3').list_objects(Bucket='anaplan-data-and-analytics-' + env + '-invh', Prefix='budget/inbound_from_edw/')
    for o in objects["Contents"]:
        if len(o["Key"]) > 0:
            last_update_date = datetime.datetime.strftime(o["LastModified"], '%Y-%m-%d')
            try:
                if 'historical/historical' in o["Key"]:
                    if last_update_date >= time_treshold:
                        file_status = (o["Key"].replace('budget/inbound_from_edw/historical/', ' ') +
                                       ' is updated.')
                        file2_dict[file_status] = last_update_date
                    else:
                        file_status = (o["Key"].replace('budget/inbound_from_edw/historical/', ' ') +
                                       ' is not updated.')
                        file2_dict[file_status] = last_update_date
            except Exception as err:
                logging.info(err)
                raise (err)
        else:
            logging.info("No objects found in the specified bucket or prefix.")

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
                <h1>Budget Planning Historical File Status ("""+env.upper()+""")</h1>
                <p> Hi, Please find below, the statuses of Budget Planning Files after today's run.</p>
                    <p>Budget planning Historical files status:</p>
                    <table>
                                    <tr>
                                        <th>FileName</th>
                                        <th>LastModifiedDate</th>
                                    <tr>
                    """
    for key, value in file2_dict.items():
        html_content += f" <tr>\n <td>{key}</td>\n <td>{value}</td>\n </tr>\n"

    html_content += """
    </table>
    </body>
        <p>Thank You</p>
    </html>
    """
    recipients = Variable.get("budgetPlanningEmailRecipients")
    recipients = ast.literal_eval(recipients)

    obj = _get_smtp_obj()
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    msg = MIMEMultipart('alternative')
    msg['Subject'] = 'Budget Planning Historical Files Status ('+env.upper()+')'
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
    dag=ld_dag
)


start_load = DummyOperator(task_id='start_load', dag=ld_dag)

end_load = DummyOperator(task_id='end_load', dag=ld_dag)

next_tasks = [invoke_flow(args) for args in ["historical_" + i for i in ast.literal_eval(Variable.get("budget_planning_queries_historical"))]]

start_load >> next_tasks >> email_trigger >> end_load
