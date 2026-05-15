from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.email_alert import email_alert, email_on_success

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2026, 1, 9),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'national-rtm-task-job',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 11 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)

start_run = DummyOperator(
    task_id="start_task",
    dag=dag
)
end_run = DummyOperator(
    task_id="end_task",
    dag=dag
)
env = Variable.get("env")

run_dbt_task = DBTOperator(
    task_id='national-rtm-task-dbt-job',
    job_name=f'National_RTM_Task_Job-{env}-invh',
    timeout=300,
    check_interval=30,
    dag=dag
)

start_run >> run_dbt_task >> end_run
