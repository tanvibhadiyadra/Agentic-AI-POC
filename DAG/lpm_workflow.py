from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.batch import new_batch
import json
from airflow.models import Variable
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
import pendulum
from airflow.operators.python_operator import BranchPythonOperator
import ast
from custom.common.email_alert import email_alert, email_on_success
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2024, 1, 12, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'lpm-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600),
    params={
        'lpm': '''{
            "id": "Leasing Property Management",
            "start_window": null,
            "end_window": null,
            "window": 1
        }'''
    }
)


def start_batch(batch_key, **kwargs):
    info_string = Variable.get('LPM_Tables_Info')
    info = ast.literal_eval(info_string)
    batch_info = kwargs['dag_run'].conf.get('lpm')
    if batch_info is None:
        batch = new_batch(info.get(batch_key))
        kwargs['ti'].xcom_push(key=info.get(batch_key), value=batch.get('batch_id'))
    else:
        batch_info = json.loads(batch_info)
        batch = new_batch(info.get(batch_key), batch_info.get('start_window'), batch_info.get('end_window'), batch_info.get('window'))
        kwargs['ti'].xcom_push(key=info.get(batch_key), value=batch.get('batch_id'))
    kwargs['ti'].xcom_push(key='start_window', value=str(datetime.strptime(str(batch.get('start_timestamp')), '%Y-%m-%d %H:%M:%S').strftime('%Y-%m-%d')))
    kwargs['ti'].xcom_push(key='end_window', value=str(datetime.strptime(str(batch.get('end_timestamp')), '%Y-%m-%d %H:%M:%S').strftime('%Y-%m-%d')))


def branch_function(**kwargs):
    execution_date = kwargs['execution_date']
    if execution_date.day in {1, 9, 19}:
        return 'run_leadtoapp_dag'
    else:
        return 'dont_run_leadtoapp_dag'


# ------------- TaskGroup Generator ----------------
def generate_parallel_tasks():
    array_elements = Variable.get('LPM_Table_Names').strip("[]").split(",")
    table_list = [element.strip().strip("'") for element in array_elements]

    with TaskGroup('parallel_tasks', dag=dag) as tg:
        for table in table_list:
            PythonOperator(
                task_id=f'start_{table}_batch',
                python_callable=start_batch,
                op_kwargs={'batch_key': table},
                provide_context=True,
                dag=dag
            )
    return tg


parallel_tasks = generate_parallel_tasks()


run_dbt_task_without_hhstatus = DBTOperator(
    task_id='lpm_dbt_job_without_hhstatus',
    job_name=f"lpm-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:lpm tag:semantic --vars '{"dailylistingsnapshot_batch_id": "{{ ti.xcom_pull(key="Daily Listing Snapshot")}}"
        ,"listingleaddetails_batch_id": "{{ ti.xcom_pull(key="Listing Lead Details")}}"
        ,"listingshowingdetails_batch_id": "{{ ti.xcom_pull(key="Listing Showing Details")}}"
        ,"householdinfo_batch_id": "{{ ti.xcom_pull(key="Household Info")}}"
        ,"propertyescalations_batch_id": "{{ ti.xcom_pull(key="Property Escalations")}}"
        ,"propertyacqstatus_batch_id": "{{ ti.xcom_pull(key="Property Acq Status")}}"
        ,"leaseapplicationevents_batch_id": "{{ ti.xcom_pull(key="Lease Application Events")}}"
        ,"residentcharges_batch_id": "{{ ti.xcom_pull(key="Resident Charges")}}"
        ,"propertylease_batch_id": "{{ ti.xcom_pull(key="Property Lease")}}"
        ,"propertystatus_batch_id": "{{ ti.xcom_pull(key="Property Status")}}"
        ,"budgetmetrics_batch_id": "{{ ti.xcom_pull(key="Budget Metrics")}}"
        ,"monthly_rent_delinquency_batch_id": "{{ ti.xcom_pull(key="Monthly Rent Delinquency")}}"
        ,"property_lease_renewal_batch_id": "{{ ti.xcom_pull(key="Property Lease Renewal")}}"
        ,"household_details_daily_snapshot_batch_id": "{{ ti.xcom_pull(key="Household Details Daily Snapshot")}}"
        ,"lpm_startdate": "{{ ti.xcom_pull(key="start_window")}}"
        ,"lpm_enddate": "{{ ti.xcom_pull(key="end_window")}}"
        }' '''
    ],
    dag=dag
)

run_dbt_task_hhstatus = DBTOperator(
    task_id='lpm_dbt_job_hhstatus',
    job_name=f"lpm-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select  cz_household_status_history
        --vars '{"household_status_history_batch_id": "{{ ti.xcom_pull(key="Household Status History")}}"
        ,"lpm_startdate": "{{ ti.xcom_pull(key="start_window")}}"
        ,"lpm_enddate": "{{ ti.xcom_pull(key="end_window")}}"
        }' '''
    ],
    dag=dag
)

run_yhat_dag = TriggerDagRunOperator(
    task_id='run_yhat_dag',
    trigger_dag_id='lpm-kpis-prediction',
    dag=dag
)

run_leadtoapp_dag = TriggerDagRunOperator(
    task_id='run_leadtoapp_dag',
    trigger_dag_id='lpm-leadtoapp-workflow',
    dag=dag
)

run_dqf_dag = TriggerDagRunOperator(
    task_id='run_dqf_dag',
    trigger_dag_id='cz_lpm_dqf',
    trigger_rule='one_success',
    dag=dag
)

dont_run_leadtoapp_dag = EmptyOperator(
    task_id='dont_run_leadtoapp_dag',
    dag=dag
)

branching = BranchPythonOperator(
    task_id='branching',
    python_callable=branch_function,
    provide_context=True,
    dag=dag,
)

trigger_property_financials_workflow = TriggerDagRunOperator(
    task_id='property_financials_filter_py',
    trigger_dag_id='property_financials_workflow',
    wait_for_completion=False,
    dag=dag
)

parallel_tasks >> run_dbt_task_without_hhstatus >> run_dbt_task_hhstatus
run_dbt_task_without_hhstatus >> [run_yhat_dag, trigger_property_financials_workflow] >> branching

branching >> dont_run_leadtoapp_dag >> run_dqf_dag
branching >> run_leadtoapp_dag >> run_dqf_dag