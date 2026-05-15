from airflow import DAG
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.email_alert import email_alert, email_on_success
from airflow.models import Variable

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2024, 3, 6),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'lpm-kpis-prediction',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
)


run_dbt_task = DBTOperator(
    task_id='yhat_dbt_job',
    job_name=f'yhat-{Variable.get("env")}-invh',
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select cz_lpm_kpi_ts_prediction'''
    ],
    dag=dag
)
run_dbt_task
