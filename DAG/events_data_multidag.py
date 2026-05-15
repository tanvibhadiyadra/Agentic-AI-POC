# Instantiate DAGs with different schedules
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
from functools import partial
from events_data_dag_configs import dag_configs
from airflow.utils.trigger_rule import TriggerRule
from airflow.sensors.external_task_sensor import ExternalTaskSensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

events_data_configs = Variable.get("events_data_configs", deserialize_json=True)


def get_date_map(process_current_day: bool):
    # Get the current day and previous day
    current_date = datetime.now()
    previous_date = current_date - timedelta(days=1)
    # Create the year-month-date map
    year_month_date_map = {}
    # Add previous day values to the map
    prev_year = str(previous_date.year)
    prev_month = f"{previous_date.month:02d}"  # Format month as 'MM'
    prev_day = f"{previous_date.day:02d}"  # Format day as 'DD'
    if prev_year not in year_month_date_map:
        year_month_date_map[prev_year] = {}
    if prev_month not in year_month_date_map[prev_year]:
        year_month_date_map[prev_year][prev_month] = []
    year_month_date_map[prev_year][prev_month].append(prev_day)
    # If process_current_day is True, add the current day values as well
    if process_current_day:
        curr_year = str(current_date.year)
        curr_month = f"{current_date.month:02d}"
        curr_day = f"{current_date.day:02d}"
        if curr_year not in year_month_date_map:
            year_month_date_map[curr_year] = {}
        if curr_month not in year_month_date_map[curr_year]:
            year_month_date_map[curr_year][curr_month] = []
        year_month_date_map[curr_year][curr_month].append(curr_day)
    return year_month_date_map


def create_dag(schedule_interval, process_current_day):
    year_month_date_map = get_date_map(process_current_day)
    return DAG(
        dag_id=dag_id,
        default_args=default_args,
        schedule_interval=schedule_interval,
        catchup=False,
        max_active_runs=1,
        dagrun_timeout=timedelta(minutes=60),
        on_failure_callback=email_alert,
        start_date=datetime(2024, 1, 1),
        params={
            source: {
                "id": source,
                "year_month_date_map": year_month_date_map,
                "load_type": "incremental"
            }
        }

    )


def get_snowflake_info():
    logging.info('Getting env info')
    ssm_client = aws_utility.create_client('ssm')

    env_value = Variable.get("env")
    snf_acc_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account')
    snf_user_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account/user')
    snf_key_value = aws_utility.get_param_value(ssm_client, '/users/snowflake/account/password')

    env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user': snf_user_value, 'snf_key': snf_key_value,
               'role': f"svc_{env_value}_etl_role"}
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'

    if env_value == 'qa':
        env_var['database'] = 'QA_RZ'
    elif env_value == 'prod':
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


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
    logging.info(f"auxiliaryList: {auxiliaryList}")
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


def get_parameter_values(batch_key, **kwargs):
    batch_info = kwargs['dag_run'].conf.get(batch_key)
    logging.info(f"Raw batch_info: {batch_info}")
    # Get the workflow configuration from dag_configs
    workflow_config = next((config for config in dag_configs if config['source'] == batch_key), {})
    process_current_day = workflow_config.get('process_current_day', False)
    logging.info(f"Process Current Day: {process_current_day}")

    if batch_info is None:
        year_month_date_map = get_date_map(process_current_day)
        load_type = "incremental"
    else:
        year_month_date_map = batch_info.get('year_month_date_map', get_date_map(process_current_day))
        load_type = batch_info.get('load_type', "incremental")
        for year, months in year_month_date_map.items():
            for month, days in months.items():
                if (not days or len(days) > 2 or len(months) > 2) and process_current_day and load_type == "incremental":
                    raise ValueError(
                        "Please provide load_type as full in case of processing more then 2 days or whole month or year data")
                elif (not days or len(days) > 1 or len(months) > 1) and not process_current_day and load_type == "incremental":
                    raise ValueError(
                        "Please provide load_type as full in case of processing more then 1 day or whole month or year data")

    param_values = {
        'year_month_date_map': year_month_date_map,
        'load_type': load_type
    }

    logging.info(f"Final param_values for {batch_key}: {param_values}")
    kwargs['ti'].xcom_push(key=f'{batch_key}_Parameters', value=param_values)


def handle_error(context, error_folder):
    s3folder = error_folder
    env = Variable.get("env")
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
            f"events-data/{s3folder}/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def check_latest_file(dataset, source, s3_folder, email_recipients, kwargs):
    try:
        logging.info(f"email_recipients: {email_recipients}")
        sf_secret = get_snowflake_info()
        env = sf_secret['env']
        available_dates = []
        missing_dates = []
        parameters = kwargs['task_instance'].xcom_pull(key=f'{source}_Parameters')
        year_month_date_map = parameters.get('year_month_date_map')

        s3_client = boto3.client('s3', region_name='us-east-1')
        bucket_name = f"data-lake-events-data-and-analytics-{env}-invh"

        for year, months in year_month_date_map.items():
            for month, dates in months.items():
                for date in dates:
                    file_path = f"data/{s3_folder}/{dataset}/{year}/{month}/{date}"
                    file_date = f"{year}-{month}-{date}"
                    logging.info(f"File Path: {file_path}.")
                    response = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=file_path)

                    # Check if the folder and files exist
                    # if 'Contents' not in response or len(response['Contents']) == 0:
                    if 'Contents' not in response or all(item['Key'].endswith('/') for item in response['Contents']):
                        logging.info(f"No file found in S3 path: {file_path}.")
                        missing_dates.append(file_date)
                        logging.info(f"Missing Dates: {missing_dates}.")
                    else:
                        logging.info(f"File found for date: {file_date}.")
                        available_dates.append(file_date)
                        logging.info(f"Available Dates: {available_dates}.")

        if missing_dates and available_dates:
            subject = f"{source.upper()} latest file not found in S3 for {dataset} for {env}"
            body = f"""\
Hi Team,

{source.upper()} file was not found for {', '.join(missing_dates)} dates for {dataset} dataset in the S3 directory on {env} env.

"""
            email_details = {
                'subject': subject,
                'body': body,
                'recipients': email_recipients
            }
            kwargs['ti'].xcom_push(key=f'email_details_{dataset}', value=email_details)
            return 0, 1
        elif missing_dates and not available_dates:
            subject = f"{source.upper()} latest file not found in S3 for {dataset} for {env}"
            body = f"""\
Hi Team,

{source.upper()} file was not found for {', '.join(missing_dates)} dates for {dataset} dataset in the S3 directory on {env} env.

"""
            email_details = {
                'subject': subject,
                'body': body,
                'recipients': email_recipients
            }
            kwargs['ti'].xcom_push(key=f'email_details_{dataset}', value=email_details)
            return 0
        elif available_dates and not missing_dates:
            return 1
    except Exception as e:
        logging.error(f"An error occurred: {str(e)}")
        raise e


def choose_branch(dataset, source, s3_folder, email_recipients, **kwargs):
    logging.info(f"source: {source}")
    parameters = kwargs['task_instance'].xcom_pull(key=f'{source}_Parameters')
    load_type = parameters.get('load_type')

    if load_type == 'incremental':
        condition = check_latest_file(dataset, source, s3_folder, email_recipients, kwargs)
        if isinstance(condition, tuple) and condition == (0, 1):
            return [f'email_trigger_for_{dataset}', f'copy_data_for_{dataset}']
        elif condition == 0:
            return f'email_trigger_for_{dataset}'
        elif condition == 1:
            return f'copy_data_for_{dataset}'
    else:
        return f'copy_data_for_{dataset}'


def start_batch(dataset, source, schema, **kwargs):
    sf_secret = get_snowflake_info()
    params = {
        'snowflake_user': sf_secret['snf_user'],
        'password': sf_secret['snf_key'],
        'account': sf_secret['snf_account'],
        'warehouse': sf_secret['warehouse'],
        'database': sf_secret['database'],
        'schema': schema,
        'snowflake_role': sf_secret['role']
    }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']

    source_name = f"{source.upper()}_{dataset}"
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, source_name)
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()

    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]

    logging.info(f"Start date: {start_date}")
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)

    batch = new_batch(source_name, start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key=source_name, value=batch.get('batch_id'))


def copy_data_to_snowflake(dataset, source, stage, file_format, schema, **kwargs):
    task_instance = kwargs['task_instance']
    parameters = kwargs['task_instance'].xcom_pull(key=f'{source}_Parameters')
    year_month_date_map = parameters.get('year_month_date_map')
    logging.info('Starting copy data from S3 to Snowflake')

    s = snowflake_audit()
    sf_secret = get_snowflake_info()
    params = {
        'snowflake_user': sf_secret['snf_user'],
        'password': sf_secret['snf_key'],
        'account': sf_secret['snf_account'],
        'warehouse': sf_secret['warehouse'],
        'database': sf_secret['database'],
        'schema': schema,
        'snowflake_role': sf_secret['role']
    }
    snowflake_cur = SnowflakeCursor(params)
    task_id = f'{source}_rz_data'
    source_name = f"{source.upper()}_{dataset}"
    current_batch_id = task_instance.xcom_pull(key=source_name)
    s.start_audit(snowflake_cur, dataset, params['schema'], task_instance.dag_id, task_id)

    file_paths = []

    for year, months in year_month_date_map.items():
        for month, dates in months.items():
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
        COPY INTO {params['database']}.{params['schema']}.{dataset}
        FROM (SELECT $1, SPLIT_PART(METADATA$FILENAME,'/',-1) AS FILE_NAME,
        '{current_batch_id}' AS BATCH_ID, current_timestamp() AS ETL_INSERTED_TIMESTAMP
        FROM @{params['database']}.{params['schema']}.{stage}/{file_path}/)
        FILE_FORMAT = (FORMAT_NAME = '{params['database']}.{params['schema']}.{file_format}');
        """
        logging.info(f"Copy command: {sql}")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)

    snowflake_cur.close()


def execute_dbt_job(datasets, source, dag, **kwargs):
    batch_ids = []
    for dataset in datasets:
        batch_id = kwargs['task_instance'].xcom_pull(key=f"{source.upper()}_{dataset}")
        if batch_id:
            batch_ids.append(f'"{source}_{dataset.lower()}_batch_id": "{batch_id}"')
    if batch_ids:
        dbt_operator = DBTOperator(
            task_id=f'{source}_dbt_job',
            job_name=f"{source}-job-{Variable.get('env')}-invh",
            steps_override=[
                f'dbt run --select tag:{source.lower()}_datasets --vars \'{{{", ".join(batch_ids)}}}\''],
            dag=dag, timeout=10800, check_interval=120, on_failure_callback=custom_failure_callback)
        dbt_operator.execute(kwargs)


def execute_cz_dag(datasets, source, dag, cz_dag_id, **kwargs):
    conf_data = {}
    parameters = kwargs['task_instance'].xcom_pull(key=f'{source}_Parameters')
    load_type = parameters.get('load_type')
    for dataset in datasets:
        batch_id = kwargs['task_instance'].xcom_pull(key=f"{source.upper()}_{dataset}")
        if batch_id:
            conf_data[f"{source}_{dataset.lower()}_batch_id"] = batch_id
    conf_data["load_type"] = load_type
    logging.info(conf_data)
    run_cz_workflow = TriggerDagRunOperator(
        task_id=f"cz_{source}_workflow",
        trigger_dag_id=cz_dag_id,
        conf=conf_data,
        dag=dag
    )
    run_cz_workflow.execute(kwargs)


def invoke_dataflow(args, dag):
    dataset = args

    branch_operator = BranchPythonOperator(
        task_id=f'branch_operator_for_{dataset}',
        python_callable=choose_branch,
        op_kwargs={"dataset": dataset, "source": source, "s3_folder": s3folder, "email_recipients": email_recipients},
        provide_context=True,
        dag=dag,
        on_failure_callback=custom_failure_callback
    )

    email_trigger = PythonOperator(
        task_id=f'email_trigger_for_{dataset}',
        python_callable=send_email,
        op_kwargs={"dataset": dataset},
        provide_context=True,
        dag=dag,
        on_failure_callback=custom_failure_callback
    )

    start_batch_task = PythonOperator(
        task_id=f'start_batch_for_{dataset}',
        python_callable=start_batch,
        op_kwargs={'dataset': dataset, "source": source, "schema": rz_schema_name},
        provide_context=True,
        on_failure_callback=custom_failure_callback,
        dag=dag
    )

    copy_command = PythonOperator(
        task_id=f"copy_data_for_{dataset}",
        python_callable=copy_data_to_snowflake,
        provide_context=True,
        op_kwargs={"dataset": dataset, "source": source, "stage": stage, "file_format": file_format, "schema": rz_schema_name},
        dag=dag,
        on_failure_callback=custom_failure_callback
    )
    if upstream_dag_id and cz_dag_id:
        start_task >> get_dag_parameter_values >> start_batch_task >> branch_operator
        branch_operator >> [email_trigger, copy_command]
        email_trigger >> end_task
        copy_command >> wait_for_upstream >> run_dbt_job_task >> run_cz_workflow >> end_task
    elif upstream_dag_id:
        start_task >> get_dag_parameter_values >> start_batch_task >> branch_operator
        branch_operator >> [email_trigger, copy_command]
        email_trigger >> end_task
        copy_command >> wait_for_upstream >> run_dbt_job_task >> end_task
    elif cz_dag_id:
        start_task >> get_dag_parameter_values >> start_batch_task >> branch_operator
        branch_operator >> [email_trigger, copy_command]
        email_trigger >> end_task
        copy_command >> run_dbt_job_task >> run_cz_workflow >> end_task
    else:
        start_task >> get_dag_parameter_values >> start_batch_task >> branch_operator
        branch_operator >> [email_trigger, copy_command]
        email_trigger >> end_task
        copy_command >> run_dbt_job_task >> end_task
    # if upstream_dag_id:
    #     start_task >> get_dag_parameter_values >> start_batch_task >> branch_operator
    #     branch_operator >> [email_trigger, copy_command]
    #     email_trigger >> end_task
    #     copy_command >> wait_for_upstream >> run_dbt_job_task >> end_task
    # else:
    #     start_task >> get_dag_parameter_values >> start_batch_task >> branch_operator
    #     branch_operator >> [email_trigger, copy_command]
    #     email_trigger >> end_task
    #     copy_command >> run_dbt_job_task >> end_task

    return [branch_operator, email_trigger, start_batch_task, copy_command]


for config in dag_configs:
    dag_id = config['dag_id']  # this represents dag name
    schedule = config['schedule']  # schedule of new dag
    source = config['source']  # this represents particular initiative
    stage = config['stage']  # stage created in snowflake for that initiative
    email_recipients = events_data_configs[config['source']]['email_recipients']
    file_format = config['file_format']  # file_format created in snowflake for that initiative
    s3folder = config['s3-folder']  # folder name for the initiative from events bucket (i.e. plaid-service, smartrent-service, yardi-service)
    datasets = events_data_configs[config['source']]['datasets']  # sub folders under the initiative(service) folder (i.e. CustomerAssetReportCreated and CustomerIncomeReportCreated for Plaid)
    process_current_day = config['process_current_day']
    upstream_dag_id = config.get('upstream_dag_id', None)
    cz_dag_id = config.get('cz_dag_id', None)
    rz_schema_name = config['rz_schema_name']  # Schema created in snowflake RZ for that initiative

    dag = create_dag(schedule, process_current_day)

    # Task definitions for each DAG
    start_task = DummyOperator(task_id='start', dag=dag)
    end_task = DummyOperator(task_id='end', dag=dag, trigger_rule=TriggerRule.NONE_FAILED,)
    custom_failure_callback = partial(handle_error, error_folder=s3folder)
    get_dag_parameter_values = PythonOperator(
        task_id='get_dag_parameter_values',
        python_callable=get_parameter_values,
        op_kwargs={'batch_key': source},
        provide_context=True,
        on_failure_callback=custom_failure_callback,
        dag=dag
    )
    run_dbt_job_task = PythonOperator(
        task_id='execute_dbt_job',
        python_callable=execute_dbt_job,
        provide_context=True,
        op_kwargs={"datasets": datasets, "source": source, "dag": dag},
        dag=dag,
        trigger_rule=TriggerRule.NONE_FAILED,
        on_failure_callback=custom_failure_callback
    )
    if upstream_dag_id:
        wait_for_upstream = ExternalTaskSensor(
            task_id='wait_for_{}'.format(upstream_dag_id),
            external_dag_id=upstream_dag_id,
            external_task_id=None,  # Wait for the upstream DAG to complete
            mode='poke',
            poke_interval=60,
            timeout=3600,
            retries=3,
            retry_delay=timedelta(minutes=5),
            trigger_rule=TriggerRule.NONE_FAILED,
        )

    if cz_dag_id:
        run_cz_workflow = PythonOperator(
            task_id=f'run_{source}_cz_workflow',
            python_callable=execute_cz_dag,
            provide_context=True,
            op_kwargs={"datasets": datasets, "source": source, "dag": dag, "cz_dag_id": cz_dag_id},
            dag=dag,
            trigger_rule=TriggerRule.NONE_FAILED,
            on_failure_callback=custom_failure_callback
        )
    # Task dependencies
    if len(datasets) == 0:
        start_task >> end_task
    else:
        tasks = [invoke_dataflow(args, dag) for args in datasets]

    tasks

    # Register the DAG in the global namespace so Airflow can pick it up
    globals()[config['dag_id']] = dag
