#####################################
# DAG for loading All MLS Transformed
# data in snowflake RZ database
#####################################

from datetime import timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
import airflow.utils.dates
import logging
import boto3
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert


default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    dag_id='sdlf-mls-transformed-data-snowflake-load',
    default_args=default_args,
    schedule_interval='30 7 * * *',  # calling daily at 7:30 AM
    catchup=False,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


# Snowflake basic authentication and database detail
def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')

    snf_acc_param = ssm_client.get_parameter(
        Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    snf_user_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')

    snf_key_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}

    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'MLS'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')
sf_secret = get_snowflake_info(client)
params = {'snowflake_user': sf_secret['snf_user'],
          'password': sf_secret['snf_key'],
          'account': sf_secret['snf_account'],
          'warehouse': sf_secret['warehouse'],
          'database': sf_secret['database'],
          'schema': sf_secret['schema'],
          'snowflake_role': 'sysadmin'
          }
env = sf_secret['env']


# TRANSFORMED_PHOENIX_SALES table loading
def load_data_TRANSFORMED_PHOENIX_SALES():
    s = snowflake_audit()
    try:
        task_id = 'load_data_TRANSFORMED_PHOENIX_SALES'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur,
                      'TRANSFORMED_PHOENIX_SALES_UNSTRUCTURED',
                      sf_secret['schema'], dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + sf_secret['database'] +
            "." + sf_secret['schema'] +
            ".TRANSFORMED_PHOENIX_SALES_UNSTRUCTURED from (select " +
            " 'mpds',*,CURRENT_TIMESTAMP() from @" +
            sf_secret['database'] + "." + sf_secret['schema'] +
            ".STG_MLS_TRANSFORMED/structured/dataengg/mpds/)" +
            " FILE_FORMAT = (FORMAT_NAME = " +
            sf_secret['database'] + "." +
            sf_secret['schema'] + ".SDLF_PARQUET);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


# TRANSFORMED_MIAMI_SALES table loading
def load_data_TRANSFORMED_MIAMI_SALES():
    s = snowflake_audit()
    try:
        task_id = 'load_data_TRANSFORMED_MIAMI_SALES'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur,
                      'TRANSFORMED_MIAMI_SALES_UNSTRUCTURED',
                      sf_secret['schema'], dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + sf_secret['database'] +
            "." + sf_secret['schema'] +
            ".TRANSFORMED_MIAMI_SALES_UNSTRUCTURED from (select  " +
            " 'mmds',*,CURRENT_TIMESTAMP() from @" +
            sf_secret['database'] + "." + sf_secret['schema'] +
            ".STG_MLS_TRANSFORMED/structured/dataengg/mmds/)" +
            " FILE_FORMAT = (FORMAT_NAME = " +
            sf_secret['database'] + "." +
            sf_secret['schema'] + ".SDLF_PARQUET);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


# TRANSFORMED_ATLANTA_SALES table loading
def load_data_TRANSFORMED_ATLANTA_SALES():
    s = snowflake_audit()
    try:
        task_id = 'load_data_TRANSFORMED_ATLANTA_SALES'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur,
                      'TRANSFORMED_ATLANTA_SALES_UNSTRUCTURED',
                      sf_secret['schema'], dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + sf_secret['database'] +
            "." + sf_secret['schema'] +
            ".TRANSFORMED_ATLANTA_SALES_UNSTRUCTURED from (select  " +
            " 'mads',*,CURRENT_TIMESTAMP() from @" +
            sf_secret['database'] + "." + sf_secret['schema'] +
            ".STG_MLS_TRANSFORMED/structured/dataengg/mads/)" +
            " FILE_FORMAT = (FORMAT_NAME = " +
            sf_secret['database'] + "." +
            sf_secret['schema'] + ".SDLF_PARQUET);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


# TRANSFORMED_PHOENIX_RENT table loading
def load_data_TRANSFORMED_PHOENIX_RENT():
    s = snowflake_audit()
    try:
        task_id = 'load_data_TRANSFORMED_PHOENIX_RENT'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur,
                      'TRANSFORMED_PHOENIX_RENT_UNSTRUCTURED',
                      sf_secret['schema'], dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + sf_secret['database'] +
            "." + sf_secret['schema'] +
            ".TRANSFORMED_PHOENIX_RENT_UNSTRUCTURED from (select  " +
            " 'mpdr',*,CURRENT_TIMESTAMP() from @" +
            sf_secret['database'] + "." + sf_secret['schema'] +
            ".STG_MLS_TRANSFORMED/structured/dataengg/mpdr/)" +
            " FILE_FORMAT = (FORMAT_NAME = " +
            sf_secret['database'] + "." +
            sf_secret['schema'] + ".SDLF_PARQUET);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


# TRANSFORMED_MIAMI_RENT table loading
def load_data_TRANSFORMED_MIAMI_RENT():
    s = snowflake_audit()
    try:
        task_id = 'load_data_TRANSFORMED_MIAMI_RENT'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur,
                      'TRANSFORMED_MIAMI_RENT_UNSTRUCTURED',
                      sf_secret['schema'], dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + sf_secret['database'] +
            "." + sf_secret['schema'] +
            ".TRANSFORMED_MIAMI_RENT_UNSTRUCTURED from (select  " +
            " 'mmdr',*,CURRENT_TIMESTAMP() from @" +
            sf_secret['database'] + "." + sf_secret['schema'] +
            ".STG_MLS_TRANSFORMED/structured/dataengg/mmdr/)" +
            " FILE_FORMAT = (FORMAT_NAME = " +
            sf_secret['database'] + "." +
            sf_secret['schema'] + ".SDLF_PARQUET);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


# TRANSFORMED_ATLANTA_RENT table loading
def load_data_TRANSFORMED_ATLANTA_RENT():
    s = snowflake_audit()
    try:
        task_id = 'load_data_TRANSFORMED_ATLANTA_RENT'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur,
                      'TRANSFORMED_ATLANTA_RENT_UNSTRUCTURED',
                      sf_secret['schema'], dag.dag_id, task_id)
        snowflake_cur.execute(
            "copy into " + sf_secret['database'] +
            "." + sf_secret['schema'] +
            ".TRANSFORMED_ATLANTA_RENT_UNSTRUCTURED from (select  " +
            " 'madr',*,CURRENT_TIMESTAMP() from @" +
            sf_secret['database'] + "." + sf_secret['schema'] +
            ".STG_MLS_TRANSFORMED/structured/dataengg/madr/)" +
            " FILE_FORMAT = (FORMAT_NAME = " +
            sf_secret['database'] + "." +
            sf_secret['schema'] + ".SDLF_PARQUET);")
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


# Start and end dummy task
start = DummyOperator(
    task_id='Start',
    dag=dag
)

end = DummyOperator(
    task_id='End',
    dag=dag
)

# All task for data loading
load_data_TRANSFORMED_PHOENIX_SALES = PythonOperator(
    task_id='load_data_TRANSFORMED_PHOENIX_SALES',
    python_callable=load_data_TRANSFORMED_PHOENIX_SALES,
    dag=dag,
    on_failure_callback=email_alert
)


load_data_TRANSFORMED_MIAMI_SALES = PythonOperator(
    task_id='load_data_TRANSFORMED_MIAMI_SALES',
    python_callable=load_data_TRANSFORMED_MIAMI_SALES,
    dag=dag,
    on_failure_callback=email_alert
)

load_data_TRANSFORMED_ATLANTA_SALES = PythonOperator(
    task_id='load_data_TRANSFORMED_ATLANTA_SALES',
    python_callable=load_data_TRANSFORMED_ATLANTA_SALES,
    dag=dag,
    on_failure_callback=email_alert
)

load_data_TRANSFORMED_PHOENIX_RENT = PythonOperator(
    task_id='load_data_TRANSFORMED_PHOENIX_RENT',
    python_callable=load_data_TRANSFORMED_PHOENIX_RENT,
    dag=dag,
    on_failure_callback=email_alert
)


load_data_TRANSFORMED_MIAMI_RENT = PythonOperator(
    task_id='load_data_TRANSFORMED_MIAMI_RENT',
    python_callable=load_data_TRANSFORMED_MIAMI_RENT,
    dag=dag,
    on_failure_callback=email_alert
)

load_data_TRANSFORMED_ATLANTA_RENT = PythonOperator(
    task_id='load_data_TRANSFORMED_ATLANTA_RENT',
    python_callable=load_data_TRANSFORMED_ATLANTA_RENT,
    dag=dag,
    on_failure_callback=email_alert
)


start >> [
    load_data_TRANSFORMED_PHOENIX_SALES,
    load_data_TRANSFORMED_MIAMI_SALES,
    load_data_TRANSFORMED_ATLANTA_SALES,
    load_data_TRANSFORMED_ATLANTA_RENT,
    load_data_TRANSFORMED_MIAMI_RENT,
    load_data_TRANSFORMED_PHOENIX_RENT
] >> end
