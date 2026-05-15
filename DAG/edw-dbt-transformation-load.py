from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
from airflow.models import Variable
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
import pendulum


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 8, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    'edw-dbt-transformation-load',
    default_args=default_args,
    max_active_runs=1,
    schedule_interval=None,
    catchup=False,
    concurrency=6,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)

with dag:
    run_dbt_task = DBTOperator(
        task_id='dbt_trigger_job',
        job_name=f"edw-transformation-job-{Variable.get('env')}-invh",
        timeout=5400,
        check_interval=120
    )
