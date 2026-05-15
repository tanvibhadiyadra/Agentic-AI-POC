from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import timedelta, datetime
from custom.common.email_alert import email_alert
from alert_modules.DQF_monitoring_alerts_utility import create_tickets_for_error_table, create_tickets_for_profiling_table, update_tickets_status


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 11, 30),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    'DQF_monitoring_alerts',
    default_args=default_args,
    catchup=False,
    schedule_interval='30 11 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=60)
)


start_load = DummyOperator(task_id='start_load', dag=dag)

end_load = DummyOperator(task_id='end_load', dag=dag)

create_jira_error = PythonOperator(
    task_id='create_jira_ticket_on_error',
    python_callable=create_tickets_for_error_table,
    provide_context=True,
    dag=dag
)

create_jira_profiling = PythonOperator(
    task_id='create_jira_ticket_on_profiling',
    python_callable=create_tickets_for_profiling_table,
    provide_context=True,
    dag=dag
)

update_jira = PythonOperator(
    task_id='update_jira_ticket_status',
    python_callable=update_tickets_status,
    provide_context=True,
    dag=dag
)


start_load >> create_jira_error >> create_jira_profiling >> update_jira >> end_load
