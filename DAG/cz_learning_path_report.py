import logging
from airflow import DAG
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.models import Variable
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.email_alert import email_alert, email_on_success


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'cz-learning-path-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    params={
        "learning_path_batch_id": ""
    }
)

env = Variable.get("env")


def modify_dbt_cmd(**kwargs):
    learning_path_batch_id = kwargs['dag_run'].conf.get('learning_path_batch_id')
    command = 'dbt run --select tag:cz_learning_path --vars "{learning_path_report_batch_id: ' + learning_path_batch_id + '}"'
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
    task_id='cz_learning_path_dbt_job',
    job_name=f'cz-learning-path-{env}',
    timeout=1200,
    check_interval=120,
    steps_override=["{{ti.xcom_pull(key='dbt command', task_ids='modify_dbt_cmd')}}", ],
    dag=dag
)

start_cz_run >> modify_dbt_cmd >> run_dbt_task >> end_cz_run
