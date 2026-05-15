from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from ast import literal_eval
from custom.common.email_alert import email_alert, email_on_success

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'cz_marketing_dqf',
    default_args=default_args,
    schedule_interval='0 14 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)

start_load = DummyOperator(task_id='start_load', dag=dag)

end_load = DummyOperator(task_id='end_load', dag=dag)
env = Variable.get("env")


def invoke_flow(args):
    config = args
    run_dbt_task = DBTOperator(
        task_id=f"{config}",
        job_name=f'quality-checks-{env}-invh',
        timeout=5400,
        check_interval=120,
        steps_override=[
            f'''dbt run --select non_standardized_dqf.py --vars '{{"non_standardized_dqf_config_name": "{config}.json" }}' '''
        ],
        dag=dag
    )
    return run_dbt_task


config_names_list = Variable.get("cz_marketing_non_standard_tables")
config_file_names = literal_eval(config_names_list)
next_tasks = [invoke_flow(args) for args in config_file_names]
start_load >> next_tasks >> end_load
