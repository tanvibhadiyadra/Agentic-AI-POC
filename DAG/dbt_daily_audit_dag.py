import logging
from datetime import datetime
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.common.DBT_Audit import DBT_AUDIT
from custom.common.email_alert import email_alert

# from custom.common.snowflake_audit import snowflake_audit

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2022, 10, 14),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    'dbt_daily_audit',
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    concurrency=4,
    on_failure_callback=email_alert,
    schedule_interval='0 */4 * * *'
)


def get_data(**context):
    try:
        logging.info('Stated Auditing pending dbt runs')
        DBT_AUDIT.audit_pending_dbt_runs()
        logging.info('Completed Auditing pending dbt runs')
    except Exception as err:
        logging.info(
            'Failed in/ to initiate audit pending dbt runs function ', err)
        raise (err)


dbt_hourly_audit = PythonOperator(
    task_id='dbt_daily_audit',
    python_callable=get_data,
    provide_context=True,
    dag=dag
)
