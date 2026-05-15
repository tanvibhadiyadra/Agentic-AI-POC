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

atlan_tableau_connection_qualified_name = Variable.get("atlan_tableau_connection_qualified_name")
tableau_site_content_url = Variable.get("tableau_site_content_url")

# DAG definition
dag = DAG(
    "atlan_tableau_workflow",
    schedule_interval="0 0 * * 1-6",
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
    job_name=f"atlan-tableau-metadata-{Variable.get('env')}-invh",
    script_args={
        "--CONNECTION_QUALIFIED_NAME": atlan_tableau_connection_qualified_name,
        "--SITE_CONTENT_URL": tableau_site_content_url,
    },
    dag=dag,
)

end_task = DummyOperator(
    task_id="end_task",
    dag=dag,
)

# Task dependencies
start_task >> glue_job_task >> end_task
