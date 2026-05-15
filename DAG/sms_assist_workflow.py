from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.batch import new_batch
import json
from airflow.models import Variable
import ast
import pendulum
from custom.common.email_alert import email_alert

# Default DAG arguments:
default_args = {
    "owner": "data-and-analytics",
    "start_date": pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    "provide_context": True,
    "retries": 0,
}

# DAG definition:
dag = DAG(
    "sms-assist-workflow",
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    schedule_interval="30 06 * * *",
    params={
        "sms_assist": """{
            "id": "Sms-assist",
            "start_window": null,
            "end_window": null,
            "window": 1
        }"""
    },
)


# Task callable: start_batch
def start_batch(batch_key, **kwargs):
    info_string = Variable.get("Sms_Assist_Tables_Info")
    info = ast.literal_eval(info_string)
    batch_info = kwargs["dag_run"].conf.get("sms_assist")
    if batch_info is None:
        batch = new_batch(info.get(batch_key))
        kwargs["ti"].xcom_push(key=info.get(batch_key),
                               value=batch.get("batch_id"))
    else:
        batch_info = json.loads(batch_info)
        batch = new_batch(
            info.get(batch_key),
            batch_info.get("start_window"),
            batch_info.get("end_window"),
            batch_info.get("window"),
        )
        kwargs["ti"].xcom_push(key=info.get(batch_key),
                               value=batch.get("batch_id"))
    kwargs["ti"].xcom_push(
        key="start_window",
        value=str(
            datetime.strptime(
                str(batch.get("start_timestamp")), "%Y-%m-%d %H:%M:%S"
            ).strftime("%Y-%m-%d")
        ),
    )
    kwargs["ti"].xcom_push(
        key="end_window",
        value=str(
            datetime.strptime(
                str(batch.get("end_timestamp")), "%Y-%m-%d %H:%M:%S"
            ).strftime("%Y-%m-%d")
        ),
    )


# Build the per-table "start batch" tasks:
tasks = []
array_elements = Variable.get("Sms_Assist_Table_Names").strip("[]").split(",")
for table in [element.strip("'") for element in array_elements]:
    task = PythonOperator(
        task_id=f"start_{table}_batch",
        python_callable=start_batch,
        op_kwargs={"batch_key": table},
        provide_context=True,
        dag=dag,
    )
    tasks.append(task)

# DBT job task:
run_dbt_task = DBTOperator(
    task_id="sms_assist_dbt_job",
    job_name=f"sms-assist-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        """dbt run --select tag:sms_assist --vars '{
        "wo_reactive_batch_id": "{{ ti.xcom_pull(key="Wo Reactive")}}"
        ,"wo_client_location_resdential_batch_id": "{{ ti.xcom_pull(key="Wo Client Location Residential")}}"
        ,"wo_event_log_batch_id": "{{ ti.xcom_pull(key="Wo Event Log")}}"
        ,"wo_chargeback_decision_batch_id": "{{ ti.xcom_pull(key="Wo Chargeback Decision")}}"
        ,"client_location_visit_batch_id": "{{ ti.xcom_pull(key="Client Location Visit")}}"
        ,"client_location_non_reactive_task_answers_batch_id": "{{ ti.xcom_pull(key="Client Location Non Reactive Task Answers")}}"
        ,"sms_assist_startdate": "{{ ti.xcom_pull(key="start_window")}}"
        ,"sms_assist_enddate": "{{ ti.xcom_pull(key="end_window")}}"
        }' """
    ],
    dag=dag,
)

# Set dependency:
tasks >> run_dbt_task
