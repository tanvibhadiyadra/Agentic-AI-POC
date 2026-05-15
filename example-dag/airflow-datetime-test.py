import logging
import boto3
import snowflake.connector
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
import tableau_tables
import time

default_args = {
'owner': 'airflow',
'start_date': datetime(2021, 12, 14, 0, 0, 0),
'provide_context': True,
'retries': 0,
'email': 'rohan.singh@invitationhomes.com',
'email_on_failure': True
}

dag = DAG(
    'airflow-datetime-test',
    schedule_interval='33 15 * * *',
    default_args=default_args,
    max_active_runs=1,
	catchup=False
)

def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')
    logging.info('Getting snowflake variables')
    snf_acc_param = ssm_client.get_parameter(Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')
    
    snf_user_param = ssm_client.get_parameter(Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')
    
    snf_key_param = ssm_client.get_parameter(Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user': snf_user_value, 'snf_key': snf_key_value}
    if(env_value == 'qa'):
        env_var['warehouse']='AWS_WH'
        env_var['database']='QA_RZ'
        env_var['schema']='DEMO'
    elif(env_value == 'prod'):
        env_var['warehouse']='AWS_WH'
        env_var['database']='PROD_AUDIT'
        env_var['schema']='TABLEAU_WORKGROUP'
    else:
        env_var['warehouse']='AWS_WH'
        env_var['database']='DEV_RZ'
        env_var['schema']='DEMO'
    return env_var

def insert_data(ti):
    logging.info('Starting demo insert snowflake')
    client = boto3.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    conn = snowflake.connector.connect(
        user = sf_secret['snf_user'],
        password = sf_secret['snf_key'],
        account = sf_secret['snf_account'],
        warehouse=sf_secret['warehouse'],
        database=sf_secret['database'],
        schema=sf_secret['schema'],
        role = 'sysadmin'
    )
    insert_query = "Insert into {}.{}.DEMO(CATEGORY) values('demo');".format(sf_secret['database'], sf_secret['schema'])
    cursor = conn.cursor()
    logging.info(insert_query)
    cursor.execute(insert_query)


demo_task = PythonOperator(
    task_id='demo_task',
    python_callable=insert_data,
    provide_context=True,
    dag=dag
)

demo_task