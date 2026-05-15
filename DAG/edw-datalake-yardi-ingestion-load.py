from datetime import datetime, timedelta
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from custom.common.batch import new_batch
from airflow.models import Variable
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
import logging
import pytz
from custom.common.aws_utility import aws_utility
from airflow.operators.python import BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "data-and-analytics",
    "start_date": datetime(2025, 5, 1),
    "provide_context": True,
    "retries": 1,
}

dag = DAG(
    "edw-datalake-yardi-ingestion-load",
    default_args=default_args,
    start_date=default_args["start_date"],
    max_active_runs=1,
    schedule_interval=None,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    catchup=False
)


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


# function to get information about snowflake client
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')
    logging.info('Getting env info')
    env_value = Variable.get('env')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    env_var = {'env': env_value,
               "snf_account": ssm_params.get('/users/snowflake/account'),
               "snf_user": ssm_params.get('/users/snowflake/account/user'),
               "snf_key": ssm_params.get('/users/snowflake/account/password')}

    # setting enviroment variable
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'IMG_MAIN'
    env_var['database'] = f'{env_value}_CZ'.upper()
    return env_var


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    env = sf_secret['env']

    source_name = "YARDI_DBO"
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, source_name)
    cursor.execute(get_batch_sql)
    batch_info = cursor.fetchall()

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


main_flow = Variable.get("yardi-downstream-flow-control", deserialize_json=True)


def check_flag(flag_name, run_task, skip_task):
    value = main_flow.get(flag_name, "yes").lower()
    return run_task if value == "yes" else skip_task


# dummy operator tasks
start_task = DummyOperator(
    task_id='start_task',
    dag=dag
)

end_task = DummyOperator(
    task_id='end_task',
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag
)

start_batch_task = PythonOperator(
    task_id='start_batch_task',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'YARDI_DBO'},
    provide_context=True,
    dag=dag
)

dbt_job_task = DBTOperator(
    task_id='trigger_dbt_job',
    job_name=f"yardi-dbo-job-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select tag:"yardi" --vars '{"yardi_dbo_batch_id": "{{ti.xcom_pull(key="YARDI_DBO")}}"}' '''
    ],
    dag=dag,
    timeout=5400,
    check_interval=120,
)
debt_reporting_dag = TriggerDagRunOperator(
    task_id='debt_reporting_dag',
    trigger_dag_id='edw-debt-reporting-dag',
    dag=dag,
    wait_for_completion=False
)

debt_reporting_gate = BranchPythonOperator(
    task_id="debt_reporting_gate",
    python_callable=lambda: check_flag(
        "debt_reporting",
        "debt_reporting_dag",
        "skip_debt_reporting"
    ),
    dag=dag
)

skip_debt_reporting = DummyOperator(
    task_id="skip_debt_reporting",
    dag=dag
)


start_task >> start_batch_task >> dbt_job_task >> debt_reporting_gate

debt_reporting_gate >> debt_reporting_dag >> end_task
debt_reporting_gate >> skip_debt_reporting >> end_task
