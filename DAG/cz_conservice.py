from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
import airflow.utils.dates
from airflow.models import DagRun
from airflow.utils.session import create_session
from sqlalchemy import desc
from airflow.models.xcom import XCom
from custom.common.email_alert import email_alert, email_on_success

default_args = {
    "owner": "data-and-analytics",
    "start_date": airflow.utils.dates.days_ago(1),
    "provide_context": True,
    "retries": 0,
}

dag = DAG(
    "cz_conservice",
    default_args=default_args,
    max_active_runs=1,
    schedule_interval=None,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


def get_dag_latest_execution_date(dag_id):

    with create_session() as session:
        latest_dagrun = (
            session.query(DagRun)
            .filter_by(dag_id=dag_id)
            .order_by(desc(DagRun.execution_date))
            .first()
        )

        latest_execution_date = latest_dagrun.execution_date if latest_dagrun else None

    return latest_execution_date


env = Variable.get("env")
conservice_last_ran_dag_id = Variable.get("Conservice_Last_Ran_Dag_Name")
# config_names_list = Variable.get("cz_conservice_non_standard_tables")
latest_dag_execution_date = get_dag_latest_execution_date(
    dag_id=conservice_last_ran_dag_id
)


# config_file_names = literal_eval(config_names_list)
# dqf_tasks = [invoke_flow(args) for args in config_file_names]


# def invoke_flow(args):
#     config = args
#     run_dbt_task = DBTOperator(
#         task_id=f"{config}",
#         job_name=f"quality-checks-{env}-invh",
#         timeout=5400,
#         check_interval=120,
#         steps_override=[
#             f"""dbt run --select non_standardized_dqf.py --vars '{{"non_standardized_dqf_config_name": "{config}.json" }}' """
#         ],
#         dag=dag,
#     )
#     return run_dbt_task


# def sleep_for_sometime(time_in_seconds):
#     time.sleep(time_in_seconds)


cz_conservice_dbt_task = DBTOperator(
    task_id="cz_conservice_dbt_task",
    job_name=f"conservice-job-{env}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        f"""dbt run --select tag:cz_conservice --vars '{{"conservice_batch_id": {XCom.get_one(
        execution_date=latest_dag_execution_date,
        key="Conservice Datasets",
        dag_id=conservice_last_ran_dag_id,
        task_id="start_conservice_batch",
    )}, "load_type":{XCom.get_one(
        execution_date=latest_dag_execution_date,
        key="Load Type",
        dag_id=conservice_last_ran_dag_id,
        task_id="start_conservice_batch",
    )} }}' """
    ],
    dag=dag,
)

# sleep_task = PythonOperator(
#     task_id="sleep_for_10_minutes",
#     python_callable=sleep_for_sometime,
#     op_kwargs={"time_in_seconds": 600},
#     provide_context=True,
#     dag=dag,
# )


# variables_fetch_task >> cz_conservice_dbt_task >> sleep_task >> dqf_tasks
cz_conservice_dbt_task
