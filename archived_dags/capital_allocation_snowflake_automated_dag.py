# This dag is created by srinath.goud@invitationhomes.com
# for unloading data from the snowflake to S3
# for the capital_allocation Report related fields
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import timedelta
import airflow.utils.dates
from snowflake.sqlalchemy import URL
from sqlalchemy import create_engine
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
import pandas as pd
import boto3
import logging
from custom.common.email_alert import email_alert
import io


# The name of the snowflake view is defined here
capital_allocation_attributes_view = \
    'capital_allocation_attributes_view'
snf_role = 'SYSADMIN'
snf_schema = 'IMG_CAPITAL_ALLOCATION'
snf_wh = 'AWS_WH'
capital_allocation = 'capital_allocation'
reit_attributes_view = 'reit_attributes_view'
cj_attributes_view = 'cj_attributes_view'
unit_mix = 'unit_mix'
UNIT_MIX_VIEW = 'UNIT_MIX_VIEW'

# DAG default arguments
default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
    'provide_context': True,
}

# scheduling the dag at every hour
schedule = '0 * * * *'

# DAG related info and alert system added for failure
dag = DAG('CAPITAL_ALLOCATION_SNOWFLAKE_AUTOMATION_DAG',
          default_args=default_args, catchup=False,
          schedule_interval=schedule,
          on_failure_callback=email_alert,
          dagrun_timeout=timedelta(minutes=60))

s3 = boto3.resource('s3')
session = boto3.session.Session()
ssm_client = session.client('ssm', region_name='us-east-1')
env = ssm_client.get_parameter(Name='env',
                               WithDecryption=True).get('Parameter'
                                                        ).get('Value')


ec2_client = boto3.client('ec2', region_name='us-east-1')
bucket = 'snowflake-datalake-' + env + '-invh'
s3_resource = boto3.resource('s3')
source_file = 'img/reports/capital_allocation/BTR_Monthly_Report.xlsx'
filename = 'img/reports/capital_allocation/BTRRaw.csv'
filename1 = 'img/reports/capital_allocation/BTRPropertyCount.csv'
filename2 = 'img/reports/capital_allocation/BTREMDCostBasis.csv'
filename3 = 'img/reports/capital_allocation/BTRTakedownCostBasis.csv'
inputlist = ['Jan 23',
             'Feb 23',
             'Mar 23',
             'Apr 23',
             'May 23',
             'Jun 23',
             'Jul 23',
             'Aug 23',
             'Sep 23',
             'Oct 23',
             'Nov 23',
             'Dec 23']

s3_sensor = S3KeySensor(
    task_id='s3_file_check',
    poke_interval=60,
    timeout=180,
    soft_fail=True,
    retries=4,
    bucket_key=source_file,
    bucket_name=bucket,
    dag=dag)

# get the snowflake authentication information


def get_snowflake_info(ssm_client):

    logging.info('Getting env info')
    env_value = env

    snf_acc_value = \
        ssm_client.get_parameter(Name='/users/snowflake/account',
                                 WithDecryption=True).get('Parameter'
                                                          ).get('Value')

    snf_user_value = \
        ssm_client.get_parameter(Name='/users/snowflake/account/user',
                                 WithDecryption=True).get('Parameter'
                                                          ).get('Value')

    snf_key_value = ssm_client.get_parameter(
        Name='/users/snowflake/account/password',
        WithDecryption=True).get(
        'Parameter').get('Value')

    env_var = {
        'env': env_value,
        'snf_account': snf_acc_value,
        'snf_user': snf_user_value,
        'snf_key': snf_key_value,
    }

    env_var['warehouse'] = snf_wh
    env_var['schema'] = snf_schema
    env_var['role'] = snf_role

    if env_value == 'qa':
        env_var['database'] = 'QA_TZ'
    elif env_value == 'prod':
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'
    return env_var


session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')
sf_secret = get_snowflake_info(client)

params = {
    'snowflake_user': sf_secret['snf_user'],
    'password': sf_secret['snf_key'],
    'account': sf_secret['snf_account'],
    'warehouse': sf_secret['warehouse'],
    'database': sf_secret['database'],
    'schema': sf_secret['schema'],
    'snowflake_role': sf_secret['role'],
}

engine = create_engine(URL(
    user=sf_secret['snf_user'],
    password=sf_secret['snf_key'],
    account=sf_secret['snf_account'],
    role=sf_secret['role'],
    database=sf_secret['database'],
    schema=sf_secret['schema'],
    warehouse=sf_secret['warehouse'],
))


cur = SnowflakeCursor(params)
s = snowflake_audit()
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# reading the capital_allocation_attributes_view data from the snowflake


def read_data_from_snowflake(tablename, connection):

    sql = 'select * from ' + tablename
    df = pd.read_sql_query(sql, connection)

    return df


def generate_capital_allocation_report(engine, tablename, S3_filename):
    try:
        s.start_s3_audit(tablename, sf_secret['schema'],
                         dag.dag_id, S3_filename)
        connection = engine.connect()

        # having the view data in dataframe

        capital_allocation_df = \
            read_data_from_snowflake(tablename,
                                     connection)

        capital_allocation_df_csv = \
            capital_allocation_df.to_csv(encoding='utf-8', index=False)
        filename = 'img/reports/capital_allocation/'+S3_filename+'.csv'

        # putting the csv format of the result into s3

        s3_resource.Object(bucket,
                           filename).put(Body=capital_allocation_df_csv)
        s.s3_success_audit(len(filename))
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)

# Python Logic on BTR excel to divide into parts


def generate_btr_data(filepath):
    s3 = boto3.client('s3')
    obj = s3.get_object(Bucket=bucket,  Key=filepath)
    data = obj['Body'].read()
    BTR_df = pd.read_excel(io.BytesIO(data),  skiprows=2,  usecols="R:AF")
    BTR_df['Date'] = BTR_df['Date'].dt.strftime('%b %y')
    def f(x): True if x == 1 else False
    BTR_df['Check'] = BTR_df['Check'].map(f)
    BTR_df['Check'] = BTR_df['Check'].map(f)
    BTR_df['Amount'] = BTR_df['Amount']/1000000
    Takedown = ['Takedown']
    EMD = ['EMD']
    BTR_df_csv = BTR_df.to_csv(encoding='utf-8',  index=True)
    df2 = BTR_df[BTR_df.iloc[:, 7:].isin(inputlist).any(axis=1)]
    df3 = df2[df2.iloc[:, 10:].isin(Takedown).any(axis=1)]
    df4 = df2[df2.iloc[:, 10:].isin(EMD).any(axis=1)]
    # df5 = df2.groupby(['IH Market', 'Type', 'Date'])
    TPCcsv = df3.groupby(['IH Market', 'Date'])['No. of Units'].sum()
    EMDcsv = df4.groupby(['IH Market', 'Date'])['Amount'].sum()
    TCBcsv = df3.groupby(['IH Market', 'Date'])['Amount'].sum()
    # BTR_df.to_csv('C:/Users/Admin/Downloads/BTRRaw.csv', index=True)
    TPCcsvv = TPCcsv.to_csv(encoding='utf-8', index=True)
    EMDcsvv = EMDcsv.to_csv(encoding='utf-8', index=True)
    TCBcsvv = TCBcsv.to_csv(encoding='utf-8', index=True)
    # putting the csv format of the result into s3

    s3_resource.Object(bucket,  filename).put(Body=BTR_df_csv)
    s3_resource.Object(bucket,  filename1).put(Body=TPCcsvv)
    s3_resource.Object(bucket,  filename2).put(Body=EMDcsvv)
    s3_resource.Object(bucket,  filename3).put(Body=TCBcsvv)
    s3_resource.Object(bucket, source_file).delete()


# All python DAG for calling above python funtion
# which used for loading csv data from Snowflake to s3
# Dag used for capital allocation data
load_reit_data = PythonOperator(
    task_id='load_reit_data',
    python_callable=generate_capital_allocation_report,
    op_kwargs={'engine': engine,
               'tablename': reit_attributes_view,
               'S3_filename': reit_attributes_view},
    dag=dag)

load_cj_data = PythonOperator(
    task_id='load_cj_data',
    python_callable=generate_capital_allocation_report,
    op_kwargs={'engine': engine,
               'tablename': cj_attributes_view,
               'S3_filename': cj_attributes_view},
    dag=dag)

load_unit_mix_data = PythonOperator(
    task_id='load_unit_mix_data',
    python_callable=generate_capital_allocation_report,
    op_kwargs={'engine': engine,
               'tablename': UNIT_MIX_VIEW,
               'S3_filename': unit_mix},
    dag=dag)

load_BTR_data = PythonOperator(
    task_id='load_BTR_data',
    python_callable=generate_btr_data,
    op_kwargs={
        'filepath': source_file},
    dag=dag)

start_load = DummyOperator(task_id='start_load', dag=dag)

end_load = DummyOperator(task_id='end_load', dag=dag)

start_load >>\
    [load_reit_data, load_cj_data, load_unit_mix_data] >> s3_sensor >>\
    load_BTR_data >> end_load
