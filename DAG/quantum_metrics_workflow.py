from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from datetime import date, timedelta, datetime
from custom.common.batch import new_batch
import traceback
import json
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
import smtplib
from airflow.configuration import conf
import pytz
from custom.common.aws_utility import aws_utility
import pendulum
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2025, 10, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 1
}

datasets = Variable.get("quantum_metrics_datasets", deserialize_json=True)

dag = DAG(
    'quantum-metrics-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 7 * * *',  # Daily at 7 AM CST
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert,
    params={
        'QM': f'''{{
            "run_date": ["{(date.today() - timedelta(days=1)).strftime('%Y-%m-%d')}"],
            "load_type": "Incremental"
        }}'''}  # Load Type can be Full Load also
)


def get_parameter_values(**kwargs):
    params = kwargs['dag_run'].conf.get('QM')
    logging.info(f"Raw params: {params}")
    if params is None:
        params = {
            'run_date': [(date.today() - timedelta(days=1)).strftime('%Y-%m-%d')],
            'load_type': "Incremental"
        }
    else:
        params = json.loads(params)
    logging.info(f"Dag run params: {params}")
    return params


def get_snowflake_info():
    logging.info('Getting env info')
    ssm_client = aws_utility.create_client('ssm')

    env_value = Variable.get("env")
    snowflake_ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    snf_acc_value = snowflake_ssm_params.get('/users/snowflake/account')
    snf_user_value = snowflake_ssm_params.get('/users/snowflake/account/user')

    env_var = {'env': env_value,
               'snf_account': snf_acc_value,
               'snf_user': snf_user_value,
               'role': f"svc_{env_value}_etl_role"}
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'QUANTUM_METRICS'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


def handle_error(context):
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
            f"quantum-metrics/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def start_batch(dataset, **kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, f"qm_{dataset}")
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch(f"qm_{dataset}", start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key=f"qm_{dataset}", value=batch.get('batch_id'))


def copy_data_to_snowflake(dataset, **kwargs):
    task_instance = kwargs['task_instance']
    batch_id = task_instance.xcom_pull(key=f'qm_{dataset}')
    parameters = get_parameter_values(**kwargs)
    # run_date = json.loads(parameters.get('run_date'))
    run_date = parameters.get('run_date')
    logging.info('Starting copy from S3 to snowflake')
    s = snowflake_audit()
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role']
              }
    snowflake_cur = SnowflakeCursor(params)
    task_id = f'copy_data_for_{dataset}'
    s.start_audit(snowflake_cur, dataset, sf_secret['schema'], dag.dag_id, task_id)
    rz_table = dataset.replace('__', '_')
    if len(run_date) == 0:
        sql = f""" COPY INTO {sf_secret['database']}.{sf_secret['schema']}.{rz_table} (RECORD, BATCH_ID, ETL_INSERTED_TIMESTAMP)
            FROM (SELECT *,'{batch_id}',current_Timestamp()
            FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_QUANTUM_METRICS/incoming_data_files/{dataset}/)
            FILE_FORMAT = (TYPE = 'PARQUET');"""
        logging.info(f"Copy command: {sql}")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
    for dt in run_date:
        sql = f""" COPY INTO {sf_secret['database']}.{sf_secret['schema']}.{rz_table} (RECORD, BATCH_ID, ETL_INSERTED_TIMESTAMP)
                FROM (SELECT *,'{batch_id}',current_Timestamp()
                FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_QUANTUM_METRICS/incoming_data_files/{dataset}/dt={dt}/)
                FILE_FORMAT = (TYPE = 'PARQUET');"""
        logging.info(f"Copy command: {sql}")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
    snowflake_cur.close()


def execute_dbt_job(datasets, dag, **kwargs):
    batch_ids = []
    for dataset in datasets:
        batch_id = kwargs['task_instance'].xcom_pull(key=f"qm_{dataset}")
        if batch_id:
            batch_ids.append(f'"qm_{dataset.lower()}_batch_id": "{batch_id}"')
    if batch_ids:
        dbt_operator = DBTOperator(
            task_id='qm_dbt_job',
            job_name=f"quantum-metrics-job-{Variable.get('env')}-invh",
            steps_override=[
                f'dbt run --select tag:qm_datasets --vars \'{{{", ".join(batch_ids)}}}\''],
            dag=dag, timeout=10800, check_interval=120, on_failure_callback=handle_error)
        dbt_operator.execute(kwargs)


start = DummyOperator(task_id='Begin', dag=dag)
end = DummyOperator(task_id='Stop', trigger_rule=TriggerRule.NONE_FAILED, dag=dag)


run_dbt_job_task = PythonOperator(
    task_id='execute_dbt_job',
    python_callable=execute_dbt_job,
    provide_context=True,
    op_kwargs={"datasets": datasets, "dag": dag},
    dag=dag,
    trigger_rule=TriggerRule.NONE_FAILED,
    on_failure_callback=handle_error
)


def invoke_dataflow(args):
    dataset = args

    start_batch_task = PythonOperator(
        task_id=f'start_batch_for_{dataset}',
        python_callable=start_batch,
        op_kwargs={'dataset': dataset},
        provide_context=True,
        on_failure_callback=handle_error,
        dag=dag
    )

    copy_command = PythonOperator(
        task_id=f"copyy_data_for_{dataset}",
        python_callable=copy_data_to_snowflake,
        provide_context=True,
        op_kwargs={"dataset": dataset},
        dag=dag,
        on_failure_callback=handle_error
    )

    start >> start_batch_task >> copy_command >> run_dbt_job_task >> end

    return [start_batch_task, copy_command]


if len(datasets) == 0:
    start >> end
else:
    tasks = [invoke_dataflow(args) for args in datasets]

tasks
