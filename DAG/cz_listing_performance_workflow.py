from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'cz-listing-performance-workflow',
    default_args=default_args,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    on_failure_callback=email_alert
)

start_load = DummyOperator(task_id='start_load', dag=dag)

end_load = DummyOperator(task_id='end_load', dag=dag)
env = Variable.get("env")

dbt_task = DBTOperator(
    task_id='dbt_trigger_job',
    job_name=f"listing-performance-{env}",
    steps_override=[
        '''dbt source freshness --select source:syndication''',
        '''dbt build --select cz_listing_history+'''],
    dag=dag, timeout=5400, check_interval=120)

start_load >> dbt_task >> end_load
