from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
import pendulum
from custom.common.email_alert import email_alert, email_on_success
from airflow.operators.dummy import DummyOperator

# Default DAG arguments:
default_args = {
    "owner": "data-and-analytics",
    "start_date": pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    "provide_context": True,
    "retries": 1,
}

# DAG definition:
dag = DAG(
    "gl-self-service",
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    schedule_interval="30 06 * * *",
)

start = DummyOperator(task_id="start_dag", dag=dag)

end = DummyOperator(task_id="end_dag", dag=dag)

# DBT job task:
run_dbt_task = DBTOperator(
    task_id="gl_self_service_dbt_job",
    job_name=f"gl-self-service-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select gl_self_service'''
    ],
    dag=dag,
)

# Set dependency:
start >> run_dbt_task >> end
