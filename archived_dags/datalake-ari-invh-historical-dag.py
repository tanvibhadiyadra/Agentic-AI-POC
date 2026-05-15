from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
import logging
import pandas as pd
import snowflake.connector as sf
from snowflake.sqlalchemy import URL
from sqlalchemy import create_engine
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'email': 'enterprisedatatechnology@invitationhomes.com',
    'email_on_failure': True
}

dag = DAG(
    'ari-fuel-historical-dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 0 2 * *'
)


# get the snowflake authentication information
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
    env_var['schema'] = 'NATIONAL_RTM'

    if(env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
    elif(env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'
    return env_var


session = boto3.session.Session()
file_check = 1
client = session.client('ssm', region_name='us-east-1')
param_filename = "fuel_historical_data_" + \
    datetime.now().strftime('%Y%m%d%H')+".json"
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


# compare tz data and load

def compare_fuel_tz_to_s3():
    try:

        sf_secret = get_snowflake_info(client)
        conn = sf.connect(
            user=sf_secret['snf_user'],
            password=sf_secret['snf_key'],
            account=sf_secret['snf_account'],
            warehouse=sf_secret['warehouse'],
            database=sf_secret['database'],
            schema=sf_secret['schema'],
            role='sysadmin'
        )
        cursor = conn.cursor()
        cursor.execute(
            "select ARIVEHICLENUMBER,TRANSACTIONDATE,AMOUNT from " +
            sf_secret['database'] + "." + sf_secret['schema'] + ".ARI_FUEL",
            timeout=600)
        query_id = cursor.sfqid
        cursor.get_results_from_sfqid(query_id)
        results = cursor.fetchall()

        df_snf = pd.DataFrame(
            results, columns=['ariVehicleNumber', 'transactionDate', 'amount'])

        s3 = boto3.client('s3', region_name='us-east-1')
        bucket = f"snowflake-datalake-{env}-invh"
        filename = 'ari-data/fuel_historical_data/'+param_filename
        print(filename)
        fileobj = s3.get_object(
            Bucket=bucket,
            Key=filename
        )
        filedata = fileobj['Body'].read()
        file_like_object = io.BytesIO(filedata)
        df = pd.read_json(file_like_object)
        if df.empty:
            print('empty file')
        else:
            df[['ariVehicleNumber', 'transactionDate']] = df[[
                'ariVehicleNumber', 'transactionDate']].astype(str)
            df2 = df[['ariVehicleNumber', 'transactionDate', 'amount']]
            df3 = df2.loc[~df2.set_index(list(df2.columns)).index.isin(
                df_snf.set_index(list(df_snf.columns)).index)]

            engine = create_engine(URL(
                user=sf_secret['snf_user'],
                password=sf_secret['snf_key'],
                account=sf_secret['snf_account'],
                warehouse=sf_secret['warehouse'],
                database=sf_secret['database'],
                schema=sf_secret['schema'],
                role='sysadmin',
            ))

            df3 = pd.merge(
                df, df_snf, left_on=['ariVehicleNumber',
                                     'transactionDate', 'amount'],
                right_on=['ariVehicleNumber', 'transactionDate', 'amount'],
                how='left', indicator='Exist')
            df3 = df3.loc[df3['Exist'] != 'both']
            df4 = df3.drop(['Exist'], axis=1)
            df4.columns = ['LESSEECODE', 'ARIVEHICLENUMBER',
                           'CLIENTVEHICLENUMBER', 'TRANSACTIONDATE',
                           'WEXACCOUNTNUMBER', 'VENDORNAME', 'SITENAME',
                           'SITEADDRESS', 'SITECITY', 'SITESTATE', 'SITEZIP',
                           'DRIVERFUELPIN', 'FIRSTNAME', 'LASTNAME',
                           'ODOMETER', 'PRODUCT', 'UNITCOST', 'GALLONS',
                           'AMOUNT', 'TRANSACTIONLOADDATE']
            df4.to_sql('ARI_FUEL', con=engine, if_exists='append', index=False)
    except Exception as err:
        print(err)
        raise(err)


compare_data_task = PythonOperator(
    task_id='compare_data_task',
    python_callable=compare_fuel_tz_to_s3,
    dag=dag
)

# Glue Job details
fuel_glue_job_name = f"datalake-ari-api-{env}-invh-historical"

fuel_glue_job_task = GlueJobOperator(
    task_id='fuel_glue_job_task',
    job_name=fuel_glue_job_name,
    script_args={
        "--param_filename": param_filename,
        "--TASK_ID": 'rule_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag
)

fuel_glue_job_task >> compare_data_task
