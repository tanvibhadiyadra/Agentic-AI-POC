from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
from datetime import datetime
import boto3
from custom.common.batch import new_batch
import airflow.utils.dates
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_utility import SnowflakeCursor
import logging
import pytz
from airflow.sensors.python import PythonSensor


# Default arguments for DAG
default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}


def get_snowflake_info():
    env_value = Variable.get("env")
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
    logging.info('Getting env info')
    snf_acc_param = ssm_client.get_parameter(Name='/users/snowflake/account',
                                             WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')
    snf_user_param = ssm_client.get_parameter(Name='/users/snowflake/account/user',
                                              WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')
    snf_key_param = ssm_client.get_parameter(Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')

    env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user':
               snf_user_value, 'snf_key': snf_key_value}
    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'img_main'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['database'] = 'DEV_RZ'
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    return env_var


# DAG definition
dag = DAG(
    'property_financials_workflow',
    schedule_interval=None,
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)


def check_edw_status(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    sf_cur = SnowflakeCursor(params)
    query = f"SELECT COUNT(*) AS COUNT FROM {sf_secret['env']}_TZ.EDW.SNF_EDW_LOAD_STATUS WHERE CAST(INSERTDATETIME AS DATE) = CURRENT_DATE() AND STATUS = 'COMPLETED'"
    logging.info("Cursor Created.")
    sf_cur.execute(query)
    response_all = sf_cur.fetchall()
    response = response_all[0][0]
    logging.info(f"Returned Response is {response}")
    if response >= 1:
        return True
    return False


def property_financials_filter(**kwargs):
    property_financials_delta_load_filter_condition = Variable.get("property_financials_delta_load_filter_condition")
    kwargs['ti'].xcom_push(key='PropertyFinancialsFilter', value=property_financials_delta_load_filter_condition)


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(sf_secret['env'], 'Property Financials')
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch('Property Financials', start_date, end_date, 1)
    kwargs['ti'].xcom_push(key='PropertyFinancials', value=batch.get('batch_id'))


property_financials_filter_py = PythonOperator(
    task_id='property_financials_filter_py',
    python_callable=property_financials_filter,
    op_kwargs={'batch_key': 'response'},
    provide_context=True, on_failure_callback=email_alert, dag=dag


)


start_propertyfinancials_batch = PythonOperator(
    task_id='start_propertyfinancials_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'response'},
    provide_context=True, on_failure_callback=email_alert, dag=dag
)


sensor_task = PythonSensor(
    task_id='sensor_task',
    python_callable=check_edw_status,
    poke_interval=300,
    soft_fail=True,
    timeout=3600,
    mode='poke',
    dag=dag,
)
start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)

dbt_task = DBTOperator(
    task_id='dbt_trigger_job',
    job_name=f"property-financials-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select 'cz_property_financials' --vars '{"property_financials_filter": "{{ti.xcom_pull(key="PropertyFinancialsFilter")}}","property_financials_batch_id": "'"'"{{ti.xcom_pull(key="PropertyFinancials")}}"'"'"}' '''],
    dag=dag, timeout=7200, check_interval=120)


start >> sensor_task >> start_propertyfinancials_batch >> property_financials_filter_py >> dbt_task >> end
