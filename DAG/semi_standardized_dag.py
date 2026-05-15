from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from ast import literal_eval
from airflow.utils.trigger_rule import TriggerRule
from custom.common.email_alert import email_alert

default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'semi_standardized_workflow',
    default_args=default_args,
    schedule_interval='30 16 * * *',
    max_active_runs=1,
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=600))

start_load = DummyOperator(task_id='start_load', dag=dag)

end_load = DummyOperator(task_id='end_load', dag=dag)
env = Variable.get("env")


def invoke_flow(args, step_number):
    config = args
    run_dbt_task = DBTOperator(
        task_id=f"{config}",
        job_name=f'semi-standardized-quality-checks-{env}-v{step_number}',
        timeout=7200,
        check_interval=30,
        steps_override=[
            f'''dbt run --select non_standardized_dqf.py --vars '{{"non_standardized_dqf_config_name": "{config}.json" }}' '''
        ],
        trigger_rule=TriggerRule.ALL_DONE,
        dag=dag
    )

    return run_dbt_task


variable_value = Variable.get("semi_standardized_table_names_all", default_var=None)

if isinstance(variable_value, str):
    variable_value = literal_eval(variable_value)


for step_number, i in enumerate(variable_value, start=1):
    i = variable_value[i]
    if isinstance(i, str):
        i = literal_eval(i)
    previous_task = start_load
    for args in i:
        current_task = invoke_flow(args, step_number)
        previous_task >> current_task
        previous_task = current_task

    previous_task >> end_load
