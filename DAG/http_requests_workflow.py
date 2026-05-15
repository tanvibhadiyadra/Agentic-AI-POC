from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.models import Variable
from datetime import datetime, timedelta
from custom.common.batch import new_batch
from custom.common.email_alert import email_alert, email_on_success
from custom.operator.dbt.DBTOperator import DBTOperator
import pytz
import pendulum

# Default arguments for the DAG
default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2024, 8, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

# Define the DAG
dag = DAG(
    'tableau-workgroup-historical',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=200),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    params={
        'httprequests': {
            "load_type": "Incremental"
        }
    }
)


# Function to start a new batch process for HTTP requests
def start_batch(**kwargs):
    start_time = datetime.now(pytz.timezone('America/Los_Angeles'))
    end_time = start_time - timedelta(days=1)  # Calculate end time as one day before
    batch = new_batch('http_requests_batch', start_time, end_time, 1)  # Create a new batch
    kwargs['ti'].xcom_push(key='http_requests_batch', value=batch.get('batch_id'))


# Task to start the HTTP requests batch process
start_http_requests_batch = PythonOperator(
    task_id='start_http_requests_batch',  # Task ID
    python_callable=start_batch,
    op_kwargs={'batch_key': 'http_requests_batch'},
    provide_context=True,
    dag=dag,
)

# Task to run DBT for HTTP request
dbt_workgroup_historical = DBTOperator(
    task_id='dbt_workgroup_historical',  # Task ID
    job_name=f"tableau-workgroup-historical-{Variable.get('env')}",
    steps_override=[  # Override the default DBT steps with batch ID
        '''dbt run --select http_requests_historical --vars '{"http_requests_batch_id": "{{ti.xcom_pull(key=\'http_requests_batch\', task_ids=\'start_http_requests_batch\')}}", "load_type": "{{params.httprequests.load_type}}"}' '''
    ],
    dag=dag,
    timeout=5400,
    check_interval=120
)

# Define the dependencies of tasks
start_http_requests_batch >> dbt_workgroup_historical
