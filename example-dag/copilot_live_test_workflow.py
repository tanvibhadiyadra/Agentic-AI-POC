# Copilot / scaffold skill live-test DAG — safe no-op task for validator smoke tests.
# Not wired to production schedules. Used by PR DAG Analysis workflow (sticky comment E2E).

import logging
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success

default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2026, 1, 1, tz='America/Chicago'),
    'provide_context': True,
    'retries': 0,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'copilot-live-test-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    tags=['copilot_skill_test'],
)


def _noop_task(**context):
    """Log run id; keeps logic out of module top level."""
    run_id = context.get('dag_run') and context['dag_run'].run_id
    logging.info('copilot_live_test_workflow noop run_id=%s', run_id)
    return 'ok'


noop = PythonOperator(
    task_id='copilot_live_test_noop',
    python_callable=_noop_task,
    provide_context=True,
    retries=0,
    dag=dag,
)

noop
