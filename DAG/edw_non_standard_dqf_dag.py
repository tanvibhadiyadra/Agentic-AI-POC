from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.sensors.python import PythonSensor
from airflow.models import Variable
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility
from airflow.operators.dummy import DummyOperator
from ast import literal_eval
import logging
import pendulum
from custom.common.email_alert import email_alert
from airflow.utils.trigger_rule import TriggerRule


default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2024, 1, 12, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
}

# schedule = ''

# if (env == 'prod'):
#     schedule = '0 6 * * *'
# else:
#     schedule = '0 8 * * *'


dag = DAG(
    'EDW_DQF_non_standardized_workflow',
    default_args=default_args,
    schedule_interval='30 10 * * *',
    max_active_runs=1,
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=600))


def check_edw_status(**kwargs):
    ssm_client = aws_utility.create_client('ssm')
    env = Variable.get("env")
    query = f"SELECT COUNT(*) AS COUNT FROM {env}_TZ.EDW.SNF_EDW_LOAD_STATUS WHERE CAST(INSERTDATETIME AS DATE) = CURRENT_DATE() AND STATUS = 'COMPLETED'"
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': ssm_params.get('/users/snowflake/account/warehouse'),
              'database': f"{env}_TZ",
              'schema': 'EDW',
              'snowflake_role': f"svc_{env}_etl_role"
              }
    cursor = SnowflakeCursor(params)
    logging.info("Cursor Created.")
    cursor.execute(query)
    response = cursor.fetchone()
    logging.info(f"Returned Response is {response[0]}")
    if response[0] == 1:
        return True
    return False


def invoke_flow(args, step_number):
    config = args
    run_dbt_task = DBTOperator(
        task_id=f"{config}",
        job_name=f'edw-quality-checks-{Variable.get("env")}-invh-v{step_number}',
        timeout=7200,
        check_interval=30,
        steps_override=[
            f'''dbt run --select edw_non_standardized_dqf.py --vars '{{"non_standardized_dqf_edw_config_name": "{config}.json" }}' '''
        ],
        trigger_rule=TriggerRule.ALL_DONE,
        dag=dag
    )

    return run_dbt_task


variable_value = Variable.get("edw_non_standard_table_names", default_var=None)

if isinstance(variable_value, str):
    variable_value = literal_eval(variable_value)


sensor_task = PythonSensor(
    task_id='sensor_task',
    python_callable=check_edw_status,
    poke_interval=60,
    soft_fail=True,
    timeout=3600,
    mode='poke',
    dag=dag,
)

end_load = DummyOperator(task_id='end_load', dag=dag)

for step_number, i in enumerate(variable_value, start=1):
    i = variable_value[i]
    if isinstance(i, str):
        i = literal_eval(i)
    previous_task = sensor_task
    for args in i:
        current_task = invoke_flow(args, step_number)
        previous_task >> current_task
        previous_task = current_task

    previous_task >> end_load
