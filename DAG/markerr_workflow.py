from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.operator.dbt.DBTOperator import DBTOperator
import airflow.utils.dates
import boto3
import logging
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.models import Variable
import traceback
import json
from custom.common.batch import new_batch
from datetime import datetime
import pytz
from datetime import timedelta


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG('markerr_workflow',
          default_args=default_args,
          catchup=False,
          schedule_interval='0 05 * * *',
          max_active_runs=1,
          dagrun_timeout=timedelta(minutes=20),
          on_failure_callback=email_alert
          )

datasets = Variable.get("markerr_datasets", deserialize_json=True)

dataset_list = ["PROPERTY_DATA_ATTRIBUTE_AGGREGATE_LEVEL", "PROPERTY_DATA_ATTRIBUTE_LEVEL",
                "PROPERTY_DATA_TRANSACTION_AGGREGATE_LEVEL", "PROPERTY_DATA_TRANSACTION_LEVEL",
                "real_rent_last_listed", "real_rent_timeseries"]


start = DummyOperator(task_id='Begin', dag=dag)

end = DummyOperator(task_id='Stop', dag=dag)


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_value = Variable.get("env")
    snf_acc_param = ssm_client.get_parameter(Name='/users/snowflake/account',
                                             WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')
    snf_user_param = ssm_client.get_parameter(Name='/users/snowflake/account/user',
                                              WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')
    snf_key_param = ssm_client.get_parameter(Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')

    dbt_token_param = ssm_client.get_parameter(
        Name='/dbt/token', WithDecryption=True)
    dbt_token_value = dbt_token_param.get('Parameter').get('Value')

    dbt_account_param = ssm_client.get_parameter(
        Name='/dbt/account_id', WithDecryption=True)
    dbt_account_value = dbt_account_param.get('Parameter').get('Value')
    dbt_account_id = int(dbt_account_value)

    env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user':
               snf_user_value, 'snf_key': snf_key_value,
               'dbt_token_value': dbt_token_value,
               'dbt_account_id': dbt_account_id}
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'markerr'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


def handle_error(context):
    env = Variable.get("env")
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.info(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    try:
        error_json_object = json.dumps(
            ''.join(
                traceback.format_exception(
                    etype=type(exception),
                    value=exception, tb=exception.__traceback__)).strip())
        logging.info(error_json_object)
        file_name = (
            f"errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'snowflake-markerr-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def copy_property_data(dataset, table, current_batch_id):
    logging.info('Starting copy property data from S3 to snowflake')
    s = snowflake_audit()
    sf_secret = get_snowflake_info(get_ssm_client())
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role",
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    task_id = 'markerr_rz_data'
    if dataset == 'PROPERTY_DATA_ATTRIBUTE_AGGREGATE_LEVEL':
        s.start_audit(snowflake_cur, table,
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = (f"copy into {env}_RZ.markerr.{table}(json_data,ETL_INSERTED_TIMESTAMP,batch_id) from (select *,current_timestamp,'{current_batch_id}' from "
               f"@{env}_RZ.markerr.STG_MARKERR_INGESTION/Property-Data/format=parquet/grain=aggregated/type=attributes-and-metrics/) FILE_FORMAT =(FORMAT_NAME=MARKERR_FILE_FORMAT) pattern='.*/.*/.*[.]parquet';")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
    elif dataset == 'PROPERTY_DATA_TRANSACTION_AGGREGATE_LEVEL':
        s.start_audit(snowflake_cur, table,
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = (f"copy into {env}_RZ.markerr.{table}(json_data,ETL_INSERTED_TIMESTAMP,batch_id) from (select *,current_timestamp,'{current_batch_id}' from "
               f"@{env}_RZ.markerr.STG_MARKERR_INGESTION/Property-Data/format=parquet/grain=aggregated/type=transactions/) FILE_FORMAT =(FORMAT_NAME=MARKERR_FILE_FORMAT) pattern='.*/.*/.*[.]parquet';")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
    elif dataset == 'PROPERTY_DATA_TRANSACTION_LEVEL':
        s.start_audit(snowflake_cur, table,
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = (f"copy into {env}_RZ.markerr.{table}(json_data,ETL_INSERTED_TIMESTAMP,batch_id) from (select *,current_timestamp,'{current_batch_id}' from "
               f"@{env}_RZ.markerr.STG_MARKERR_INGESTION/Property-Data/format=parquet/grain=property-level/type=transactions/) FILE_FORMAT =(FORMAT_NAME=MARKERR_FILE_FORMAT) pattern='.*/.*/.*[.]parquet';")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
    elif dataset == 'PROPERTY_DATA_ATTRIBUTE_LEVEL':
        s.start_audit(snowflake_cur, table,
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = (f"copy into {env}_RZ.markerr.{table}(json_data,ETL_INSERTED_TIMESTAMP,batch_id) from (select *,current_timestamp,'{current_batch_id}' from "
               f"@{env}_RZ.markerr.STG_MARKERR_INGESTION/Property-Data/format=parquet/grain=property-level/type=attributes-and-metrics/) FILE_FORMAT =(FORMAT_NAME=MARKERR_FILE_FORMAT) pattern='.*/.*/.*[.]parquet';")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
    elif dataset == 'real_rent_timeseries':
        s.start_audit(snowflake_cur, table,
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = (f"copy into {env}_RZ.markerr.{table}(json_data,ETL_INSERTED_TIMESTAMP,batch_id) from (select *,current_timestamp,'{current_batch_id}' from "
               f"@{env}_RZ.markerr.STG_MARKERR_INGESTION/Real-Rent-Property/format=parquet/style=timeseries/) FILE_FORMAT =(FORMAT_NAME=MARKERR_FILE_FORMAT) pattern='.*/.*/.*[.]parquet';")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
    elif dataset == 'real_rent_last_listed':
        s.start_audit(snowflake_cur, table,
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = (f"copy into {env}_RZ.markerr.{table}(json_data,ETL_INSERTED_TIMESTAMP,batch_id) from (select *,current_timestamp,'{current_batch_id}' from "
               f"@{env}_RZ.markerr.STG_MARKERR_INGESTION/Real-Rent-Property/format=parquet/style=last_listed/) FILE_FORMAT =(FORMAT_NAME=MARKERR_FILE_FORMAT) pattern='.*/.*/.*[.]parquet';")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
    snowflake_cur.close()


def copy_data_to_snowflake(dataset, table, **kwargs):
    task_instance = kwargs['task_instance']
    current_batch_id = task_instance.xcom_pull(key='Markerr Datasets')
    if dataset in dataset_list:
        copy_property_data(dataset, table, current_batch_id)
    else:

        logging.info('Starting copy from S3 to snowflake')
        s = snowflake_audit()
        sf_secret = get_snowflake_info(get_ssm_client())
        params = {'snowflake_user': sf_secret['snf_user'],
                  'password': sf_secret['snf_key'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': f"svc_{sf_secret['env']}_etl_role",
                  }
        snowflake_cur = SnowflakeCursor(params)
        env = sf_secret['env']
        task_id = 'markerr_rz_data'
        s.start_audit(snowflake_cur, table,
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = (f"copy into {env}_RZ.markerr.{table}(json_data,ETL_INSERTED_TIMESTAMP,batch_id) from (select *,current_timestamp,'{current_batch_id}' from "
               f"@{env}_RZ.markerr.STG_MARKERR_INGESTION/{dataset}/) FILE_FORMAT =(FORMAT_NAME=MARKERR_FILE_FORMAT) pattern='.*/.*/.*[.]parquet';")
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()


def start_batch(**kwargs):
    sf_secret = get_snowflake_info(get_ssm_client())
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role",
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, 'Markerr Datasets')
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch('Markerr Datasets', start_date, end_date, 1)
    kwargs['ti'].xcom_push(key='Markerr Datasets', value=batch.get('batch_id'))


def get_ssm_client():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    return client


def get_dbt_token():
    return get_snowflake_info(get_ssm_client())['dbt_token_value']


start_markerr_batch = PythonOperator(
    task_id='start_markerr_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'response'},
    provide_context=True, on_failure_callback=handle_error, dag=dag
)

dbt_job_task = DBTOperator(
    task_id='trigger_dbt_job', token=get_dbt_token(),
    account_id=Variable.get("account_id"),
    job_name=f"markerr-job-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select tag:markerr_data+ --vars '{"markerr_batch_id": "{{ ti.xcom_pull(key="Markerr Datasets")}}"}' '''],
    dag=dag, timeout=5400, check_interval=120, on_failure_callback=handle_error)


def invoke_dataflow(args):
    dataset = args
    table_name = args.replace('-', '_')

    copy_command = PythonOperator(
        task_id=f"invoke_dataflow_{dataset}",
        python_callable=copy_data_to_snowflake,
        provide_context=True,
        op_kwargs={"dataset": dataset, "table": table_name},
        dag=dag,
        on_failure_callback=handle_error
    )

    return start >> start_markerr_batch >> copy_command >> dbt_job_task >> end


if len(datasets) == 0:
    start >> end
else:
    tasks = [invoke_dataflow(args) for args in datasets]


tasks
