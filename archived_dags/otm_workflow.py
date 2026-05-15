from airflow import DAG
from airflow.operators.python_operator import PythonOperator, BranchPythonOperator
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
import boto3
import logging
from datetime import timedelta, datetime
from custom.common.email_alert import email_alert
import json
import traceback
from custom.common.batch import new_batch
from airflow.models import Variable
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
import pytz
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.configuration import conf
from custom.operator.dbt.DBTOperator import DBTOperator
from dateutil.relativedelta import relativedelta
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

datasets = Variable.get("otm_datasets", deserialize_json=True)
email_recipients = Variable.get("otm_email_recipients", deserialize_json=True)
current_date = datetime.today().date()
previous_day_date = current_date - relativedelta(days=1)
previous_day_year = previous_day_date.strftime('%Y')
previous_day_month = previous_day_date.strftime('%m')
previous_day = previous_day_date.strftime('%d')

# current_year = datetime.now().strftime('%Y')
# current_month = datetime.now().strftime('%m')
# current_day = str(datetime.now().day - 1)


dag = DAG(
    'otm-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 12 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert,
    params={
        'otm': {
            "id": "otm",
            "years": [previous_day_year],
            "months": [previous_day_month],
            "dates": [previous_day],
            "load_type": "incremental"
        }
    }

)


start = DummyOperator(task_id='Begin', dag=dag)
end = DummyOperator(task_id='Stop', dag=dag)


def get_parameter_values(batch_key, **kwargs):
    batch_info = kwargs['dag_run'].conf.get(batch_key)
    # logging.info(f"Raw batch_info: {batch_info}")
    if batch_info is None:
        years = [previous_day_year]
        months = [previous_day_month]
        dates = [previous_day]
        load_type = "incremental"
    else:
        # batch_info = json.loads(batch_info)
        # logging.info(f"Parsed batch_info: {batch_info}")
        years = batch_info.get('years', [previous_day_year])  # List of years
        months = batch_info.get('months', [previous_day_month])  # List of months
        dates = batch_info.get('dates', [previous_day])  # List of dates
        load_type = batch_info.get('load_type', "incremental")

        # Ensure only single year, month and date is provided for incremental load
        # if load_type == "incremental" and (len(years) or len(months) or len(dates)) > 1:
        if load_type == "incremental" and (len(years) > 1 or len(months) > 1 or len(dates) > 1):
            raise ValueError("Only single year, month and date should be provided for incremental load.")

    param_values = {
        'years': years,
        'months': months,
        'dates': dates,
        'load_type': load_type
    }
    logging.info(f"Final param_values: {param_values}")
    kwargs['ti'].xcom_push(key='Parameters', value=param_values)


def get_snowflake_info():
    logging.info('Getting env info')
    ssm_client = aws_utility.create_client('ssm')

    env_value = aws_utility.get_param_value(ssm_client, 'env')
    snf_acc_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account')
    snf_user_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account/user')
    snf_key_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account/password')

    env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user': snf_user_value, 'snf_key': snf_key_value,
               'warehouse': 'AWS_WH', 'schema': 'OTM'}

    if env_value == 'qa':
        env_var['database'] = 'QA_RZ'
    elif env_value == 'prod':
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


def handle_error(context):
    sf_secret = get_snowflake_info()
    env = sf_secret['env']
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.info(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    try:
        error_json_object = json.dumps(
            ''.join(
                traceback.format_exception(
                    type(exception),
                    value=exception, tb=exception.__traceback__)).strip())
        logging.info(error_json_object)
        file_name = (
            f"yardi-service/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'data-lake-events-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


# def get_s3_folder_and_source(dataset):
#     if dataset == 'customer_asset':
#         s3_folder = 'CustomerAssetReportCreated'
#         source = 'Plaid Asset Datasets'
#     elif dataset == 'customer_income':
#         s3_folder = 'CustomerIncomeReportCreated'
#         source = 'Plaid Income Datasets'
#     else:
#         raise ValueError(f"Unknown dataset: {dataset}")

#     s3_var = {'s3_folder': s3_folder, 'source': source}
#     return s3_var


def check_latest_file(dataset, kwargs):
    try:
        sf_secret = get_snowflake_info()
        env = sf_secret['env']

        parameters = kwargs['task_instance'].xcom_pull(key='Parameters')
        years = parameters.get('years')
        months = parameters.get('months')
        dates = parameters.get('dates')

        year = years[0]
        month = months[0]
        date = dates[0]

        # s3_details = get_s3_folder_and_source(dataset)
        # s3_folder = s3_details['s3_folder']
        file_path = f"data/yardi-service/{dataset}/{year}/{month}/{date}"
        file_date = f"{year}-{month}-{date}"
        logging.info(f"File Path: {file_path}.")

        # List all files in the S3 directory
        s3_client = boto3.client('s3', region_name='us-east-1')
        bucket_name = f"data-lake-events-data-and-analytics-{env}-invh"
        response = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=file_path)

        # Check if the folder and files exist
        if 'Contents' not in response or len(response['Contents']) == 0:
            logging.info(f"No file found in S3 path: {file_path}.")
            subject = f"OTM latest file not found in S3 for {dataset} for {env}"
            body = f"""\
Hi Team,

OTM file was not found for {file_date} date for {dataset} dataset in the S3 directory on {env} env.

"""
            email_details = {
                'subject': subject,
                'body': body,
                'recipients': email_recipients
            }
            kwargs['ti'].xcom_push(key=f'email_details_{dataset}', value=email_details)
            return 0
        else:
            logging.info(f"Latest file found in S3 path: {file_path}.")
            return 1
    except Exception as e:
        logging.error(f"An error occurred: {str(e)}")
        raise e


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def send_email(dataset, **kwargs):
    email_details = kwargs['task_instance'].xcom_pull(key=f'email_details_{dataset}')
    obj = get_smtp_obj()
    ALERT_TO = []
    auxiliaryList = email_details.get('recipients')
    for key in auxiliaryList.keys():
        ALERT_TO.append(auxiliaryList[key])

    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    msg = MIMEMultipart()
    msg['Subject'] = email_details.get('subject')
    msg['From'] = smtp_from
    mime_body = MIMEText(email_details.get('body'), 'plain')
    msg.attach(mime_body)

    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


def choose_branch(dataset, **kwargs):
    parameters = kwargs['task_instance'].xcom_pull(key='Parameters')
    load_type = parameters.get('load_type')
    if load_type == 'incremental':
        condition = check_latest_file(dataset, kwargs)
        if condition == 0:
            return f'email_trigger_for_{dataset}'
        else:
            return f'start_otm_batch_for_{dataset}'
    else:
        return f'start_otm_batch_for_{dataset}'


def start_batch(dataset, **kwargs):
    sf_secret = get_snowflake_info()
    params = {
        'snowflake_user': sf_secret['snf_user'],
        'password': sf_secret['snf_key'],
        'account': sf_secret['snf_account'],
        'warehouse': sf_secret['warehouse'],
        'database': sf_secret['database'],
        'schema': sf_secret['schema'],
        'snowflake_role': 'sysadmin'
    }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']

    # s3_details = get_s3_folder_and_source(dataset)
    # source = s3_details['source']
    source = f"OTM_{dataset}"
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, source)
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()

    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]

    logging.info(f"Start date: {start_date}")
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)

    batch = new_batch(source, start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key=source, value=batch.get('batch_id'))


def copy_data_to_snowflake(dataset, **kwargs):
    task_instance = kwargs['task_instance']
    parameters = kwargs['task_instance'].xcom_pull(key='Parameters')
    years = parameters.get('years')
    months = parameters.get('months')
    dates = parameters.get('dates')
    load_type = parameters.get('load_type')

    logging.info('Starting copy data from S3 to Snowflake')

    s = snowflake_audit()
    sf_secret = get_snowflake_info()
    params = {
        'snowflake_user': sf_secret['snf_user'],
        'password': sf_secret['snf_key'],
        'account': sf_secret['snf_account'],
        'warehouse': sf_secret['warehouse'],
        'database': sf_secret['database'],
        'schema': sf_secret['schema'],
        'snowflake_role': 'sysadmin'
    }
    snowflake_cur = SnowflakeCursor(params)
    task_id = 'otm_rz_data'

    # s3_details = get_s3_folder_and_source(dataset)
    source = f"OTM_{dataset}"
    # s3_folder = s3_details['s3_folder']
    current_batch_id = task_instance.xcom_pull(key=source)
    s.start_audit(snowflake_cur, dataset, sf_secret['schema'], dag.dag_id, task_id)

    file_paths = []

    if load_type == "incremental":
        year = years[0]
        month = months[0]
        date = dates[0]
        file_path = f"{dataset}/{year}/{month}/{date}"
        file_paths.append(file_path)
    else:
        # Full load scenarios
        for year in years:
            for month in months:
                if dates:
                    for date in dates:
                        file_path = f"{dataset}/{year}/{month}/{date}"
                        file_paths.append(file_path)
                else:
                    file_path = f"{dataset}/{year}/{month}"
                    file_paths.append(file_path)
            if not months:
                file_path = f"{dataset}/{year}"
                file_paths.append(file_path)

    for file_path in file_paths:
        logging.info(f"File Path: {file_path}")
        sql = f"""
        COPY INTO {sf_secret['database']}.{sf_secret['schema']}.{dataset}
        FROM (SELECT $1, SPLIT_PART(METADATA$FILENAME,'/',-1) AS FILE_NAME,
        '{current_batch_id}' AS BATCH_ID, current_timestamp() AS ETL_INSERTED_TIMESTAMP
        FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_OTM_DATA/{file_path}/)
        FILE_FORMAT = (FORMAT_NAME = '{sf_secret['database']}.{sf_secret['schema']}.OTM_FILE_FORMAT');
        """
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)

    snowflake_cur.close()


get_dag_parameter_values = PythonOperator(
    task_id='get_dag_parameter_values',
    python_callable=get_parameter_values,
    op_kwargs={'batch_key': 'otm'},
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)


def execute_dbt_job(**kwargs):
    batch_ids = []
    for dataset in datasets:
        batch_id = kwargs['task_instance'].xcom_pull(key=f"OTM_{dataset}")
        if batch_id:
            batch_ids.append(f'"otm_{dataset.lower()}_batch_id": "{batch_id}"')
    if batch_ids:
        dbt_operator = DBTOperator(
            task_id='otm_dbt_job',
            job_name=f"otm-job-{Variable.get('env')}-invh",
            steps_override=[
                f'dbt run --select tag:otm_datasets --vars \'{{{", ".join(batch_ids)}}}\''],
            dag=dag, timeout=5400, check_interval=120, on_failure_callback=handle_error)
        dbt_operator.execute(kwargs)


run_dbt_job_task = PythonOperator(
    task_id='execute_dbt_job_for_otm',
    python_callable=execute_dbt_job,
    provide_context=True,
    dag=dag,
    trigger_rule=TriggerRule.NONE_FAILED,
    on_failure_callback=handle_error
)


def invoke_dataflow(args):
    dataset = args

    branch_operator = BranchPythonOperator(
        task_id=f'branch_operator_for_{dataset}',
        python_callable=choose_branch,
        op_kwargs={"dataset": dataset},
        provide_context=True,
        dag=dag,
        on_failure_callback=handle_error
    )

    email_trigger = PythonOperator(
        task_id=f'email_trigger_for_{dataset}',
        python_callable=send_email,
        op_kwargs={"dataset": dataset},
        provide_context=True,
        dag=dag,
        on_failure_callback=handle_error
    )

    start_otm_batch = PythonOperator(
        task_id=f'start_otm_batch_for_{dataset}',
        python_callable=start_batch,
        op_kwargs={'dataset': dataset},
        provide_context=True,
        on_failure_callback=handle_error,
        dag=dag
    )

    copy_command = PythonOperator(
        task_id=f"copy_data_for_{dataset}",
        python_callable=copy_data_to_snowflake,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    start >> get_dag_parameter_values >> branch_operator
    branch_operator >> [email_trigger, start_otm_batch]
    email_trigger >> end
    start_otm_batch >> copy_command >> run_dbt_job_task >> end

    return [branch_operator, email_trigger, start_otm_batch, copy_command]


if len(datasets) == 0:
    start >> end
else:
    tasks = [invoke_dataflow(args) for args in datasets]

tasks
