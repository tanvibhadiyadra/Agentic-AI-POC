from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.sensors.python import PythonSensor
from airflow.models import Variable
import snowflake.connector as sf
from custom.common.aws_utility import aws_utility
from airflow.operators.dummy import DummyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from ast import literal_eval
import logging
import pendulum
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2024, 1, 13, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
}

env = Variable.get("env")


dag = DAG(
    'EDW_DQF_non_standardized_workflow_1',
    default_args=default_args,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600))


def check_edw_status(**kwargs):
    ssm_client = aws_utility.create_client('ssm')
    env = aws_utility.get_param_value(ssm_client, 'env')
    query = f"SELECT COUNT(*) AS COUNT FROM {env}_TZ.EDW.SNF_EDW_LOAD_STATUS WHERE CAST(INSERTDATETIME AS DATE) = CURRENT_DATE() AND STATUS = 'COMPLETED'"
    cursor = sf.connect(
        user=aws_utility.get_param_value(ssm_client, '/users/snowflake/account/user'),
        password=aws_utility.get_param_value(ssm_client, '/users/snowflake/account/password'),
        account=aws_utility.get_param_value(ssm_client, '/users/snowflake/account')
    ).cursor()
    logging.info("Cursor Created.")
    cursor.execute(query)
    response = cursor.fetchone()
    logging.info(f"Returned Response is {response[0]}")
    if response[0] == 1:
        return True
    return False


def invoke_flow(args):
    config = args
    run_dbt_task = DBTOperator(
        task_id=f"{config}",
        job_name=f'edw-quality-checks-{env}-invh',
        timeout=7200,
        check_interval=60,
        steps_override=[
            f'''dbt run --select edw_non_standardized_dqf.py --vars '{{"non_standardized_dqf_edw_config_name": "{config}.json" }}' '''
        ],
        dag=dag
    )

    return run_dbt_task


variable_value = Variable.get("edw_non_standard_table_names", default_var=None)

if isinstance(variable_value, str):
    variable_value = literal_eval(variable_value)

config_names_list = variable_value["edw_non_standard_table_names_set2"]

if isinstance(config_names_list, str):
    config_names_list = literal_eval(config_names_list)

next_tasks = [invoke_flow(args) for args in config_names_list]


sensor_task = PythonSensor(
    task_id='sensor_task',
    python_callable=check_edw_status,
    poke_interval=60,
    soft_fail=True,
    timeout=3600,
    mode='poke',
    dag=dag,
)


trigger_EDW_DQF_non_standardized_workflow_2 = TriggerDagRunOperator(
    task_id='trigger_EDW_DQF_non_standardized_workflow_2',
    trigger_dag_id='EDW_DQF_non_standardized_workflow_2',
    wait_for_completion=True,
    trigger_rule=TriggerRule.ALL_DONE,
    dag=dag
)

start_load = DummyOperator(task_id='start_load', dag=dag)

end_load = DummyOperator(task_id='end_load', dag=dag)

start_load >> sensor_task >> next_tasks >> trigger_EDW_DQF_non_standardized_workflow_2 >> end_load
