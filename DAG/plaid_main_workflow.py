import logging
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
from datetime import timedelta
from custom.common.email_alert import email_alert, email_on_success
from airflow.operators.dummy import DummyOperator
from custom.operator.dbt.DBTOperator import DBTOperator


# Default arguments for the DAG
default_args = {
    "owner": "data-and-analytics",
    "start_date": airflow.utils.dates.days_ago(1),
    "provide_context": True,
    "retries": 0,
}


# Define the DAG
dag = DAG(
    'cz-plaid-idv',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=200),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    params={
        "load_type": "incremental",
        "plaid_customeridentitysessionupdatedv1_batch_id": ""
    }
)


# Dummy start and end tasks
start_cz_run = DummyOperator(
    task_id="start_cz_run",
    dag=dag
)

end_cz_run = DummyOperator(
    task_id="end_cz_run",
    dag=dag
)


# Function to modify and construct DBT command dynamically
def modify_dbt_cmd(**kwargs):
    plaid_batch_id = kwargs['dag_run'].conf.get('plaid_customeridentitysessionupdatedv1_batch_id', '')
    load_type = kwargs['params']['load_type']
    command = (
        f'dbt run --select cz_identity_verification_metrics '
        f'--vars "{{plaid_customeridentitysessionupdatedv1_batch_id: \'{plaid_batch_id}\', load_type: \'{load_type}\'}}"'
    )
    logging.info(f'DBT command: {command}')
    kwargs['ti'].xcom_push(key='dbt command', value=command)


# PythonOperator to prepare DBT command
modify_dbt_cmd_task = PythonOperator(
    task_id='modify_dbt_cmd',
    python_callable=modify_dbt_cmd,
    provide_context=True,
    dag=dag
)


# Custom DBTOperator task to run the command
dbt_identity_verification_metrics = DBTOperator(
    task_id='dbt_identity_verification_metrics',
    job_name=f"cz-plaid-idv-{Variable.get('env')}",
    steps_override=["{{ti.xcom_pull(key='dbt command', task_ids='modify_dbt_cmd')}}"],
    timeout=5400,
    check_interval=120,
    dag=dag
)


# DAG Task Dependencies
start_cz_run >> modify_dbt_cmd_task >> dbt_identity_verification_metrics >> end_cz_run
