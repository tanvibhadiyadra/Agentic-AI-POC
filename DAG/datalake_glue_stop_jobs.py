from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from datetime import datetime
import boto3

default_args = {
    'owner': 'data-and-analytics',
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    dag_id="datalake_glue_stop_jobs",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,  # Run on demand
    catchup=False
)


def stop_gluejob():
    job_name = Variable.get("gluejob_name")
    glue_client = boto3.client('glue')
    response = glue_client.get_job_runs(JobName=job_name)
    run_ids = [run['Id'] for run in response['JobRuns'] if run['JobRunState'] == 'RUNNING']
    glue_client.batch_stop_job_run(JobName=job_name, JobRunIds=run_ids)
    print(f"Successfully stopped running {job_name} for job run ids : {run_ids}")


glue_stop_task = PythonOperator(
    task_id="stop_gluejob",
    python_callable=stop_gluejob,
    dag=dag
)

glue_stop_task
