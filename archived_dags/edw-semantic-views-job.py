from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
from airflow.models import Variable
import pendulum
from custom.operator.dbt.DBTOperator import DBTOperator


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2025, 9, 10, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-semantic-views-job',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


def call_views_to_tables_conversion(**kwargs):
    # Construct the dbt command
    dbt_command = 'dbt run --select tag:EDW_SEMANTIC_BI'

    # Create a DBTOperator task
    dbt_task = DBTOperator(
        task_id='trigger_dbt_cube_tables_job',
        job_name=f"edw-bi-tables-{(Variable.get('env')).lower()}-job-invh",
        steps_override=[dbt_command],
        dag=dag,
        timeout=5400,
        check_interval=120
    )
    dbt_task.execute(kwargs)


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

call_views_to_tables_conversion = PythonOperator(
    task_id='call_views_to_tables_conversion',
    python_callable=call_views_to_tables_conversion,
    provide_context=True,
    dag=dag
)


end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow
start_extract >> call_views_to_tables_conversion >> end_extraction
