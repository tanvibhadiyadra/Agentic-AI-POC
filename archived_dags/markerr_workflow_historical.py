from airflow import DAG
from airflow.operators.python_operator import PythonOperator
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
from datetime import datetime


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

datasets = Variable.get("markerr_datasets", deserialize_json=True)

dataset_list = ["Crime", "Income-and-Employment", "Population"]


dag = DAG(
    'markerr_workflow_historical',
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert
)


start = DummyOperator(task_id='Begin', dag=dag)

end = DummyOperator(task_id='Stop', dag=dag)


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')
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
    env_var['schema'] = 'markerr'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'
    return env_var


session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')
sf_secret = get_snowflake_info(client)
env = sf_secret['env']


def handle_error(context):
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


def insert_data_to_new_tz_schema(dataset, table):
    logging.info('Starting markerr_insert_data_to_new_tz_schema')
    s = snowflake_audit()
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': 'sysadmin'
              }
    snowflake_cur = SnowflakeCursor(params)
    task_id = 'markerr_insert_data_to_new_tz_schema'
    s.start_audit(snowflake_cur, table,
                  sf_secret['schema'], dag.dag_id, task_id)
    if dataset in dataset_list:
        schema_name = "DEMOGRAPHIC"
    else:
        schema_name = "PROPERTY"
    sql = f"""INSERT INTO {schema_name}.{table}
SELECT * EXCLUDE(TIMESTAMP),'MARKERR' as DATA_SOURCE,TIMESTAMP,0 as BATCH_ID FROM {table};"""
    logging.info(sql)
    snowflake_cur.execute(sql)
    res = snowflake_cur.fetchall()
    logging.info(res)
    s.end_success_audit(res)
    snowflake_cur.close()


def invoke_dataflow(args):
    dataset = args
    table_name = args.replace('-', '_')

    insert_data_new_tz_schema = PythonOperator(
        task_id=f"invoke_dataflow_{dataset}",
        python_callable=insert_data_to_new_tz_schema,
        provide_context=True,
        op_kwargs={"dataset": dataset, "table": table_name},
        dag=dag,
        on_failure_callback=handle_error
    )

    return start >> insert_data_new_tz_schema >> end


if len(datasets) == 0:
    start >> end
else:
    tasks = [invoke_dataflow(args) for args in datasets]


tasks
