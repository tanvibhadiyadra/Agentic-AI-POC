from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
from airflow.operators.dummy import DummyOperator
from ast import literal_eval
from airflow.utils.trigger_rule import TriggerRule
from custom.common.email_alert import email_alert
import pendulum

default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'yardi-dbo-dqf-dag',
    default_args=default_args,
    schedule_interval={
        'prod': '03 11 * * *',
        'qa': '30 12 * * *'}.get(Variable.get("env").lower(), '30 13 * * *'),
    max_active_runs=1,
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=600))

start_load = DummyOperator(task_id='start_load', dag=dag)

end_load = DummyOperator(task_id='end_load', dag=dag)


def invoke_flow(args, table_set_index):
    config = args
    run_dbt_task = DBTOperator(
        task_id=f"{config}",
        job_name=f'yardi-quality-checks-{Variable.get("env")}-invh-v{table_set_index}',
        timeout=7200,
        check_interval=30,
        steps_override=[
            f'''dbt run --select non_standardized_dqf.py --vars '{{"non_standardized_dqf_config_name": "{config}.json" }}' '''
        ],
        trigger_rule=TriggerRule.ALL_DONE,
        dag=dag
    )

    return run_dbt_task


yardi_tables = Variable.get("yardi_dqf_table_names", default_var=None)

if isinstance(yardi_tables, str):
    yardi_tables = literal_eval(yardi_tables)


for table_set_index, table_set in enumerate(yardi_tables, start=1):
    table_set = yardi_tables[table_set]
    if isinstance(table_set, str):
        table_set = literal_eval(table_set)
    previous_task = start_load
    for args in table_set:
        current_task = invoke_flow(args, table_set_index)
        previous_task >> current_task
        previous_task = current_task

    previous_task >> end_load
