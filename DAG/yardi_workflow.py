from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.batch import new_batch
import json
from custom.common.email_alert import email_alert
import pendulum
from airflow.models import Variable
import ast


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2024, 1, 12, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'yardi-rcz-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='30 6 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    params={
        'lpm': '''{
            "id": "Yardi Workflow",
            "start_window": null,
            "end_window": null,
            "window": 1
        }'''
    }
)


def start_batch(batch_key, **kwargs):
    info_string = Variable.get('Yardi_Tables_Info')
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


tasks = []
array_elements = Variable.get('Yardi_Table_Names').strip("[]").split(",")
for table in [element.strip("'") for element in array_elements]:
    task = PythonOperator(
        task_id=f'start_{table}_batch',
        python_callable=start_batch,
        op_kwargs={'batch_key': table},
        provide_context=True,
        dag=dag
    )
    tasks.append(task)

run_dbt_task = DBTOperator(
    task_id='yardi_dbt_job',
    job_name=f"yardi-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:yardi --vars '{"attributename_batch_id": "{{ ti.xcom_pull(key="Attribute Name")}}"
        ,"attributevalue_batch_id": "{{ ti.xcom_pull(key="Attribute Value")}}"
        ,"chargtyp_batch_id": "{{ ti.xcom_pull(key="Chargtyp")}}"
        ,"creditcheckmitsdetail_batch_id": "{{ ti.xcom_pull(key="Credit Checkmits Detail")}}"
        ,"lease_history_batch_id": "{{ ti.xcom_pull(key="Lease History")}}"
        ,"tenant_history_batch_id": "{{ ti.xcom_pull(key="Tenant History")}}"
        ,"label_batch_id": "{{ ti.xcom_pull(key="Label")}}"
        ,"propattributes_batch_id": "{{ ti.xcom_pull(key="Propattributes")}}"
        ,"property_batch_id": "{{ ti.xcom_pull(key="Property")}}"
        ,"prospect_history_batch_id": "{{ ti.xcom_pull(key="Prospect History")}}"
        ,"tenant_batch_id": "{{ ti.xcom_pull(key="Tenant")}}"
        ,"tenstatus_batch_id": "{{ ti.xcom_pull(key="Tenstatus")}}"
        ,"trans_batch_id": "{{ ti.xcom_pull(key="Trans")}}"
        ,"unit_status_batch_id": "{{ ti.xcom_pull(key="Unit Status")}}"
        ,"unit_batch_id": "{{ ti.xcom_pull(key="Unit")}}"
        ,"yardi_startdate": "{{ ti.xcom_pull(key="start_window")}}"
        ,"yardi_enddate": "{{ ti.xcom_pull(key="end_window")}}"
        }' '''
    ],
    dag=dag
)

tasks >> run_dbt_task
