import logging
from airflow import DAG
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python_operator import BranchPythonOperator
from airflow.models import Variable
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.email_alert import email_alert, email_on_success

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'cz-syndication-metrics-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=40),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    params={
        "source": "",
        "batch_id": ""
    },
)


def modify_dbt_cmd(**kwargs):
    source = kwargs['dag_run'].conf.get('source')
    batch_id = kwargs['dag_run'].conf.get('batch_id')
    if source == 'ZILLOW':
        command = 'dbt run --select "cz_syndication_market_report" --vars "{zillow_listings_batch_id: ' + batch_id + ', syndication_data_source: ZILLOW}"'
    else:
        command = 'dbt run --select cz_syndication_market_report --vars "{apartmentsdotcom_listing_batch_id: ' + batch_id + ', syndication_data_source: apartments.com}"'
    logging.info(f'DBT command: {command}')
    kwargs['ti'].xcom_push(key='dbt command', value=command)


def choose_dqf_task(**kwargs):
    source = kwargs['dag_run'].conf.get('source')
    if source == 'ZILLOW':
        return ['run_syndication_dqf_dag']
    else:
        return []  # No task to execute for non-ZILLOW sources


start_cz_run = DummyOperator(
    task_id="start_cz_run",
    dag=dag
)
end_cz_run = DummyOperator(
    task_id="end_cz_run",
    trigger_rule='none_failed',
    dag=dag
)

modify_dbt_cmd = PythonOperator(
    task_id='modify_dbt_cmd',
    python_callable=modify_dbt_cmd,
    provide_context=True,
    dag=dag
)

run_dbt_task = DBTOperator(
    task_id='cz_syndication_market_report_dbt_job',
    job_name=f'cz-syndication-market-report-{Variable.get("env")}',
    timeout=2100,
    check_interval=120,
    steps_override=["{{ti.xcom_pull(key='dbt command', task_ids='modify_dbt_cmd')}}", ],
    dag=dag
)


run_syndication_dqf_dag = TriggerDagRunOperator(
    task_id='run_syndication_dqf_dag',
    trigger_dag_id='cz_syndication_dqf',
    dag=dag
)

cz_dqf_branch_operator = BranchPythonOperator(
    task_id='branch_operator',
    python_callable=choose_dqf_task,
    provide_context=True,
    dag=dag
)

start_cz_run >> modify_dbt_cmd >> run_dbt_task >> cz_dqf_branch_operator >> [run_syndication_dqf_dag] >> end_cz_run
