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
    "retries": 1,
}

# DAG definition
dag = DAG(
    "atlan_glossary_to_pdf",
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert,
    max_active_runs=1
)

# Define tasks
start_task = DummyOperator(
    task_id="start_task",
    dag=dag,
)

glue_job_task = GlueJobOperator(
    task_id="Atlan_glossary_to_pdf_glue_job",
    job_name=f"atlan-glossary-to-pdf-{Variable.get('env')}-invh",
    dag=dag,
)

end_task = DummyOperator(
    task_id="end_task",
    dag=dag,
)

# Task dependencies
start_task >> glue_job_task >> end_task
