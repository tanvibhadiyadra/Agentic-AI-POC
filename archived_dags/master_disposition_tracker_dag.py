import os
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
import airflow.utils.dates
from custom.img.transformation_modules import main_method
from snowflake.sqlalchemy import URL
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
import pandas as pd
import boto3
import logging
from custom.common.email_alert import email_alert

filler_props = 'FILLER_PROPS'
history_table = 'HISTORY_TABLE'
mdt_output = 'MDT_OUTPUT'
ih_staging = 'IH_STAGING'
market_data = 'MARKET_DATA'
scheduled_closing_dates = 'scheduled_closing_dates'
MDT_Report_Rent_and_Vacate_date = 'MDT_Report_Rent_and_Vacate_date'
MDT_Closed_Funded_Additional_Data = 'MDT_Closed_Funded_Additional_Data'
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

schedule = '30 11 * * *'

dag = DAG(
    'master_disposition_tracker_dag',
    default_args=default_args,
    catchup=False,
    schedule_interval=schedule,
    on_failure_callback=email_alert
)

s3 = boto3.resource('s3')
session = boto3.session.Session()
ssm_client = session.client('ssm', region_name='us-east-1')
env = ssm_client.get_parameter(
    Name='env', WithDecryption=True).get('Parameter').get('Value')
non_fnma_flag = ssm_client.get_parameter(
    Name='/img_reports/scheduled_closing_dates/non_fnma_flag',
    WithDecryption=True).get('Parameter').get('Value')
current_year_flag = ssm_client.get_parameter(
    Name='/img_reports/scheduled_closing_dates/current_year_flag',
    WithDecryption=True).get('Parameter').get('Value')

security_groups = ''
subnet = ''
ec2_client = boto3.client('ec2', region_name='us-east-1')
sg_all = ec2_client.describe_security_groups()
sn_all = ec2_client.describe_subnets()
for sg in sg_all['SecurityGroups']:
    if sg['GroupName'] == "img-reports-security-group":
        security_groups = (sg['GroupId'])
for sn in sn_all['Subnets']:
    for tag in sn['Tags']:
        if tag['Value'] == env+"-general-private-us-east-1a":
            subnet = (sn['SubnetId'])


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

engine = create_engine(URL(
    user=sf_secret['snf_user'],
    password=sf_secret['snf_key'],
    account=sf_secret['snf_account'],
    role=sf_secret['role'],
    database=sf_secret['database'],
    schema=sf_secret['schema'],
    warehouse=sf_secret['warehouse']
))

cur = SnowflakeCursor(params)
s = snowflake_audit()
logger = logging.getLogger()
logger.setLevel(logging.INFO)


def load_data_to_snowflake(tableName, filepath, **context):

    logging.info('Starting copy from S3 to snowflake')
    task_id = context['ti'].task_id
    try:
        print("Start ETL Job")
        s.start_audit(cur, tableName, snf_schema,
                      dag.dag_id, task_id)
        cur.execute("truncate table "+tableName+";")
        logger.info(cur.fetch_single_element())
        cur.execute(
            "COPY INTO "+tableName +
            " FROM @STG_IMG_REPORTS/reports/" +
            "master_disposition_tracker/"+filepath+";")
        res = cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise(err)

    cur.close()


def read_data_from_snowflake(tablename, connection):

    sql = 'select * from '+tablename
    df = pd.read_sql_query(sql, connection)

    return df


def generate_scheduled_closing_dates_report(engine, tablename):
    try:
        s.start_s3_audit(tablename, sf_secret['schema'],
                         dag.dag_id, 'load_scheduled_closing_dates_data')
        connection = engine.connect()
        Session = sessionmaker(bind=engine)
        market_df = read_data_from_snowflake(market_data, connection)
        newco_yardi_code = read_data_from_snowflake(ih_staging, connection)
        mdt_output_df = read_data_from_snowflake(mdt_output, connection)
        # non_fnma_flag=non_fnma_flag
        # current_year_flag=current_year_flag

        final_scheduled_closing_dates_df = main_method(
            market_df, newco_yardi_code, mdt_output_df, non_fnma_flag,
            current_year_flag)

        sql1 = 'truncate table '+tablename
        session = Session()
        session.execute(sql1)
        session.commit()
        session.close()
        final_scheduled_closing_dates_df.to_sql(
            tablename, con=engine, if_exists='append', index=False)
        s.s3_success_audit(len(final_scheduled_closing_dates_df))
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise(err)


filler_props_fargate = EcsRunTaskOperator(
    task_id="filler_props_fargate",
    region="us-east-1",
    dag=dag,
    aws_conn_id="aws_ecs",
    cluster=os.environ.get("CLUSTER_NAME", "img-reports"),
    task_definition=os.environ.get("TASK_DEFINITION", "img-reports"),
    launch_type="FARGATE",
    platform_version="LATEST",
    overrides={
        "containerOverrides": [],
    },
    network_configuration={
        "awsvpcConfiguration": {
            "securityGroups": [security_groups],
            "subnets": [subnet],
        },
    }
)

mdt_output_fargate = EcsRunTaskOperator(
    task_id="img-mdt-reports",
    region="us-east-1",
    dag=dag,
    aws_conn_id="aws_ecs",
    cluster=os.environ.get("CLUSTER_NAME", "img-reports"),
    task_definition=os.environ.get("TASK_DEFINITION", "img-mdt-reports"),
    launch_type="FARGATE",
    platform_version="LATEST",
    overrides={
        "containerOverrides": [],
    },
    network_configuration={
        "awsvpcConfiguration": {
            "securityGroups": [security_groups],
            "subnets": [subnet],
        },
    }
)

load_filler_props_data = PythonOperator(
    task_id='load_filler_props_data', python_callable=load_data_to_snowflake,
    op_kwargs={'tableName': filler_props,
               'filepath': 'filler_props/output_files/filler_props.csv'},
    dag=dag
)

load_ih_staging_data = PythonOperator(
    task_id='load_ih_staging_data', python_callable=load_data_to_snowflake,
    op_kwargs={'tableName': ih_staging,
               'filepath': 'salesforce_disposition_report/dispositions.csv'},
    dag=dag
)

load_MDT_Closed_Funded_Additional_Data_data = PythonOperator(
    task_id='load_MDT_Closed_Funded_Additional_Data_data',
    python_callable=load_data_to_snowflake,
    op_kwargs={'tableName': MDT_Closed_Funded_Additional_Data,
               'filepath': 'salesforce_disposition_report'
               '/MDT_Closed_Funded_Additional_Data.csv'},
    dag=dag
)

load_MDT_Report_Rent_and_Vacate_date_data = PythonOperator(
    task_id='load_MDT_Report_Rent_and_Vacate_date_data',
    python_callable=load_data_to_snowflake,
    op_kwargs={'tableName': MDT_Report_Rent_and_Vacate_date,
               'filepath': 'salesforce_disposition_report'
               '/MDT_Report_Rent_and_Vacate_date.csv'},
    dag=dag
)

load_history_table_data = PythonOperator(
    task_id='load_history_table_data',
    python_callable=load_data_to_snowflake,
    op_kwargs={'tableName': history_table,
               'filepath': 'mdt_out/output_files/history_table2021.csv'},
    dag=dag
)

load_mdt_output_data = PythonOperator(
    task_id='load_mdt_output_data',
    python_callable=load_data_to_snowflake,
    op_kwargs={'tableName': mdt_output,
               'filepath': 'mdt_out/output_files/mdt_output.csv'},
    dag=dag
)

load_scd_data = PythonOperator(
    task_id='load_scheduled_closing_dates_data',
    python_callable=generate_scheduled_closing_dates_report,
    op_kwargs={'engine': engine, 'tablename': scheduled_closing_dates},
    dag=dag
)

start_load = DummyOperator(
    task_id='start_load',
    dag=dag
)

dummy_load = DummyOperator(
    task_id='dummy_load',
    dag=dag
)

end_load = DummyOperator(
    task_id='end_load',
    dag=dag
)

start_load >> filler_props_fargate >> [
    load_filler_props_data, load_ih_staging_data,
    load_MDT_Closed_Funded_Additional_Data_data,
    load_MDT_Report_Rent_and_Vacate_date_data] >> dummy_load
start_load >> mdt_output_fargate >> [
    load_history_table_data,
    load_mdt_output_data] >> dummy_load >> load_scd_data >> end_load
