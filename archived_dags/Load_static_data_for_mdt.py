from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
import boto3
import logging
from custom.common.email_alert import email_alert

dispositions_list = 'DISPOSITIONS_LIST'
disposition_forecast = 'DISPOSITION_FORECAST'
snf_role = 'SYSADMIN'
snf_schema = "IMG_DISPOSITION_TRACKER"
snf_wh = 'AWS_WH'

default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'provide_context': True
}

dag = DAG(
    'load_static_data_for_mdt',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    on_failure_callback=email_alert
)

s3 = boto3.resource('s3')
session = boto3.session.Session()
ssm_client = session.client('ssm', region_name='us-east-1')
env = ssm_client.get_parameter(
    Name='env', WithDecryption=True).get('Parameter').get('Value')


def get_snowflake_info(ssm_client):

    logging.info('Getting env info')
    env_value = env

    snf_acc_value = ssm_client.get_parameter(
        Name='/users/snowflake/account',
        WithDecryption=True).get('Parameter').get('Value')

    snf_user_value = ssm_client.get_parameter(
        Name='/users/snowflake/account/user',
        WithDecryption=True).get(
        'Parameter').get('Value')

    snf_key_value = ssm_client.get_parameter(
        Name='/users/snowflake/account/password',
        WithDecryption=True).get(
        'Parameter').get('Value')

    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}

    env_var['warehouse'] = snf_wh
    env_var['schema'] = snf_schema
    env_var['role'] = snf_role

    if(env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
    elif(env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'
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
          'snowflake_role': sf_secret['role']
          }


cur = SnowflakeCursor(params)
s = snowflake_audit()
logger = logging.getLogger()
logger.setLevel(logging.INFO)


def load_data_to_snowflake(tableName, filepath):

    logging.info('Starting copy from S3 to snowflake')
    try:
        print("Start ETL Job")
        s.start_audit(cur, tableName, snf_schema,
                      dag.dag_id, 'copy_data')
        cur.execute("truncate table "+tableName+";")
        logger.info(cur.fetch_single_element())
        cur.execute(
            "COPY INTO "+tableName+" FROM ( SELECT $1,$2,$3,$4," +
            "TO_DATE($5,'DD-MM-YYYY'),$6,$7,$8," +
            "TO_DATE($9,'DD-MM-YYYY') FROM @STG_IMG_REPORTS/reports/" +
            "master_disposition_tracker/"+filepath+");")
        res = cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise(err)

    cur.close()


def load_disposition_forecast_table_data(src_tableName, target_tableName):

    logging.info('load data using data from another table in snowflake')
    try:
        print("Start ETL Job")
        s.start_audit(cur, target_tableName, snf_schema,
                      dag.dag_id, 'insert_data')
        cur.execute("truncate table "+target_tableName+";")
        logger.info(cur.fetch_single_element())
        sql1 = "INSERT INTO "+target_tableName + \
            " SELECT DISTINCT MARKET," +\
            "DISPO_MONTH AS MONTH," +\
            "COUNT(YARDI_PROPERTY_CODE) OVER " +\
            "(PARTITION BY MARKET,MONTH) AS UNIT_MIX," +\
            "SUM(PROJECTED_NET_PROCEEDS) OVER " +\
            "(PARTITION BY MARKET,MONTH)/1000000 as ADJ_NET_PROCEEDS " +\
            "FROM "+src_tableName+";"

        cur.execute(sql1)

        res = cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)

    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise(err)

    cur.close()


load_dispositions_list_data = PythonOperator(
    task_id='load_dispositions_list_data',
    python_callable=load_data_to_snowflake,
    op_kwargs={'tableName': dispositions_list,
               'filepath': 'mdt_out/input_files/dispositions_list.csv'},
    dag=dag
)

load_disposition_forecast_table_data = PythonOperator(
    task_id='load_disposition_forecast_table_data',
    python_callable=load_disposition_forecast_table_data,
    op_kwargs={'src_tableName': dispositions_list,
               'target_tableName': disposition_forecast},
    dag=dag
)

load_dispositions_list_data >> load_disposition_forecast_table_data
