from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable
from custom.common.email_alert import email_alert
# from custom.common.snowflake_audit import snowflake_audit

# Default arguments for DAG
default_args = {
    "owner": "airflow",
    "start_date": days_ago(1),
    "provide_context": True,
    "retries": 0,
}

# DAG definition
dag = DAG(
    "atlan_term_linking_workflow",
    schedule_interval="0 0 * * 0",
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert,
)

# Define tasks
start_task = DummyOperator(
    task_id="start_task",
    dag=dag,
)

glue_job_task = GlueJobOperator(
    task_id="execute_atlan_update_glue_job",
    job_name=f"atlan-term-linking-{Variable.get('env')}-invh",
    script_args={
        "--keywords": f"{Variable.get('term_linking_databases')}"
    },
    dag=dag,
)

end_task = DummyOperator(
    task_id="end_task",
    dag=dag,
)

# Task dependencies
start_task >> glue_job_task >> end_task
