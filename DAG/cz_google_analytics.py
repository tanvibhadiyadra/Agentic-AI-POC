import logging
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.models import Variable
from datetime import datetime
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.email_alert import email_alert, email_on_success

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2024, 9, 20),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'cz-google-analytics-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    params={
        "batch_id": ""
    },
)

env = Variable.get("env")


def modify_dbt_cmd(**kwargs):
    batch_id = kwargs['dag_run'].conf.get('batch_id')
    command = 'dbt run --select tag:cz_googleanalytics --vars "{google_analytics_batch_id: ' + batch_id + '}"'
    logging.info(f'DBT command: {command}')
    kwargs['ti'].xcom_push(key='dbt command', value=command)


start_cz_run = DummyOperator(
    task_id="start_cz_run",
    dag=dag
)
end_cz_run = DummyOperator(
    task_id="end_cz_run",
    dag=dag
)

modify_dbt_cmd = PythonOperator(
    task_id='modify_dbt_cmd',
    python_callable=modify_dbt_cmd,
    provide_context=True,
    dag=dag
)

run_dbt_task = DBTOperator(
    task_id='cz_google_analytics_dbt_job',
    job_name=f'cz-google-analytics-{env}',
    timeout=15000,
    check_interval=120,
    steps_override=["{{ti.xcom_pull(key='dbt command', task_ids='modify_dbt_cmd')}}", ],
    dag=dag
)

start_cz_run >> modify_dbt_cmd >> run_dbt_task >> end_cz_run
