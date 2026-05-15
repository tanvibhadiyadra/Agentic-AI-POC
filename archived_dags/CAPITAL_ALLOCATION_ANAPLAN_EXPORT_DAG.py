# This dag is to load module files in snowflake that are
# exported from anaplan to S3
import datetime
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
import pandas as pd
import io
import boto3
import logging
import snowflake.connector
from custom.common.email_alert import email_alert
from io import StringIO

# the name of the snowflake tables are defined here
Tables_list = [
    {
        "STG_TABLES": 'STG_JV_CAP',
        "TABLES": 'JV_CAP',
        "FILENAMES": 'JV_CAP.csv'
    },
    {
        "STG_TABLES": 'STG_REIT_CAP',
        "TABLES": 'REIT_CAP',
        "FILENAMES": 'REIT_CAP.csv'
    },
    {
        "STG_TABLES": 'STG_ACQUISITIONS',
        "TABLES": 'ACQUISITIONS',
        "FILENAMES": 'acquistions_Snowflake.csv'
    },
    {
        "STG_TABLES": 'STG_OTHER_ACQUISITIONS',
        "TABLES": 'OTHER_ACQUISITIONS',
        "FILENAMES": 'other_acquistions_Snowflake.csv'
    },
    {
        "STG_TABLES": 'STG_IMG_COMBINED_DEPLOYMENT',
        "TABLES": 'IMG_COMBINED_DEPLOYMENT',
        "FILENAMES": 'IMG_Combined_deployment_Snowflake.csv'
    },
    {
        "STG_TABLES": 'STG_PROPERTY_MIX_DATA',
        "TABLES": 'PROPERTY_MIX_DATA',
        "FILENAMES": 'Property_mix_Data.csv'
    },
    {
        "STG_TABLES": 'STG_GROWTH_ASSUMPTIONS_2022',
        "TABLES": 'GROWTH_ASSUMPTIONS_2022',
        "FILENAMES": 'GROWTH_Assumptions_HPA.csv'
    },
    {
        "STG_TABLES": 'STG_CAPITAL_ALLOCATION_BUDGET',
        "TABLES": 'CAPITAL_ALLOCATION_BUDGET',
        "FILENAMES": 'Capital_Allocation_Budget.csv'
    },
    {
        "STG_TABLES": 'STG_CAPITAL_ALLOCATION_OVERRIDE',
        "TABLES": 'CAPITAL_ALLOCATION_OVERRIDE',
        "FILENAMES": 'Capital_Allocation_Override.csv'
    }
]

data = ['Scenario 1', 'Scenario 2', 'Scenario 3', 'Scenario 4', 'Scenario 5']
snf_role = 'SYSADMIN'
snf_schema = "IMG_CAPITAL_ALLOCATION"
snf_wh = 'INVH_EDW_SNOWFLAKE'


# DAG default arguments
default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'provide_context': True
}

schedule = '0 * * * *'
# DAG related info and alert system added for failure
dag = DAG(
    'capital_allocation_anaplan_export',
    default_args=default_args,
    catchup=False,
    schedule_interval=schedule,
    on_failure_callback=email_alert
)

s3 = boto3.resource('s3')
session = boto3.session.Session()
ssm_client = session.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env = env_param.get('Parameter').get('Value')
bucket = 'snowflake-datalake-' + env + '-invh'
ec2_client = boto3.client('ec2', region_name='us-east-1')
# get the snowflake authentication information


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

params = {'snowflake_user': sf_secret['snf_user'],
          'password': sf_secret['snf_key'],
          'account': sf_secret['snf_account'],
          'warehouse': sf_secret['warehouse'],
          'database': sf_secret['database'],
          'schema': sf_secret['schema'],
          'snowflake_role': sf_secret['role']
          }

snowflake_conn = snowflake.connector.connect(
    user=sf_secret['snf_user'],
    password=sf_secret['snf_key'],
    account=sf_secret['snf_account'],
    warehouse=sf_secret['warehouse'],
    database=sf_secret['database'],
    schema=sf_secret['schema'],
    role=sf_secret['role']
)

snf_audit = snowflake_audit()
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# check the s3 file whether it is true or false


def check_flag(filepath):
    obj = s3.Object(bucket, filepath)
    res = obj.get()['Body'].read()
    df = pd.read_csv(io.BytesIO(res))
    print(df.columns)
    print(df)
    is_true = df['Flag'] == 1
    print(is_true)
    df1 = df[is_true]
    print(df1)
    print(df1)
    filter_values = df1['Scenario'].tolist()
    print(filter_values)
    return filter_values


# update the csv file in s3 with flag as false after running the dag
def update_flag():
    Scenario = []
    Scenario = data
    df = {'Flag': [0, 0, 0, 0, 0], 'Scenario': Scenario}
    df = pd.DataFrame(df, columns=['Flag', 'Scenario'], index=None)
    lf = df.to_csv(encoding='utf-8', index=False)
    s3.Object(
        bucket, 'img/reports/capital_allocation/' +
        'CapAllocationExportToSnowflakeFlag.csv').put(Body=lf)


#  combining different files and generating one csv file with filter values
def generate_file_s3(filename, csv_name, filter_values):
    file_name = '/anaplan/files/' + filename
    files_param = ssm_client.get_parameter(Name=file_name, WithDecryption=True)
    files = files_param.get('Parameter').get('Value')
    df_list = []
    generated_files = []
    generated_files = files.split(',')
    print(generated_files)
    print(type(generated_files))
    for e in generated_files:
        s3_client = boto3.client('s3')
        response = s3_client.get_object(
            Bucket=bucket, Key='img/reports/capital_allocation/'+e)
        data = response['Body'].read().decode('utf-8')
        generated_df = pd.read_csv(StringIO(data))
        if len(df_list) != 0:
            merge_df = pd.merge(df_list[0], generated_df, on=[
                                'Markets', 'Period', 'Version'], how='inner')
            df_list.pop(0)
            df_list.append(merge_df)
            merge_df[merge_df['Version'].isin(filter_values)]
        else:
            df_list.append(generated_df)

    df_result = df_list[0]
    generated_result_csv = df_result.to_csv(encoding='utf-8', index=False)
    print(type(generated_result_csv))
    filename = 'img/reports/capital_allocation/' + csv_name
    s3.Object(bucket, filename).put(Body=generated_result_csv)

# generating scenario based csv files


def generate_scenario_based_file_s3(filepath, filter_values):
    obj = s3.Object(bucket, 'img/reports/capital_allocation/'+filepath)
    res = obj.get()['Body'].read()
    df = pd.read_csv(io.BytesIO(res))
    print(df)
    filter_values = filter_values
    print(filter_values)
    file_csv = df.loc[df['Version'].isin(filter_values)]
    file_csv_df = file_csv.to_csv(
        encoding='utf-8', index=False)
    filename = "img/reports/capital_allocation/" + \
        filepath
    s3.Object(bucket, filename).put(Body=file_csv_df)


# loading data to stage tables in snowflake
def load_data_to_snowflake_stg(tableName, filepath):

    logging.info('Starting copy from S3 to snowflake')
    try:
        print("Start ETL Job")
        cur = snowflake_conn.cursor()
        snf_audit.start_audit(cur, tableName, snf_schema,
                              dag.dag_id, 'copy_data')
        # truncate the stage tables
        truncate_query = "truncate table "+tableName+";"
        cur.execute(truncate_query)
        # copy the data into table from stage
        copy_query = 'COPY INTO '+tableName+' FROM @' + env + \
            '_TZ.IMG_DISPOSITION_TRACKER.STG_IMG_REPORTS/reports/' + \
            'capital_allocation/'+filepath+' FORCE = TRUE;'
        cur.execute(copy_query)
        res = cur.fetchall()
        logging.info(res)
        snf_audit.end_success_audit(res)
        cur.close()
    except Exception as err:
        print(err)
        snf_audit.end_failure_audit(err)
        raise (err)


# Inserting data from stage to target including batch_id
def Insert_data_to_snowflake(stg_tableName, tableName, batch_id):

    logging.info('Starting copy from S3 to snowflake')
    print("Start inserting from stage to main table")
    cur = snowflake_conn.cursor()
    # Inserting into main table from stage table
    query = "Insert into "+env+"_TZ."+snf_schema+"." + tableName + \
        " select * from " + env + "_TZ." + snf_schema + "." + \
        stg_tableName + \
        " stg left join (select "+batch_id+")b \
         on 1=1"
    cur.execute(query)
    insert_query = "Insert into BATCH_CONTROL(batch_id,batch_time,Table_name) \
        values(" + batch_id + ",'"+str(datetime.datetime.now())+"',\
            '"+tableName+"');"
    print(insert_query)
    cur.execute(insert_query)
    cur.close()


def get_batch_id():
    cur = snowflake_conn.cursor()
    query = "select "+env+"_TZ."+snf_schema+".batch_id.nextval"
    cur.execute(query)
    batch_id = cur.fetchone()[0]
    return str(batch_id)


# trigerring the dag based on


def trigger_anaplan_export(filename):
    filter_values = check_flag(filename)
    if len(filter_values) != 0:
        update_flag()
        print("Flag Updated")
        file_list = [
            {
                "filename": 'acquisition_files',
                "csv_name": 'acquistions_Snowflake.csv',
            },
            {
                "filename": 'other_acquisitions',
                "csv_name": 'other_acquistions_Snowflake.csv',
            },
            {
                "filename": 'IMG_Combined_deployment',
                "csv_name": 'IMG_Combined_deployment_Snowflake.csv',
            }
        ]
        for x in file_list:
            print(x['filename'], x['csv_name'])
            generate_file_s3(x['filename'], x['csv_name'], filter_values)
        FILE_NAMES = [
            'JV_CAP.csv',
            'REIT_CAP.csv',
            'Property_mix_Data.csv',
            'GROWTH_Assumptions_HPA.csv',
            'Capital_Allocation_Budget.csv',
            'Capital_Allocation_Override.csv'
        ]
        for e in FILE_NAMES:
            generate_scenario_based_file_s3(e, filter_values)
        for i in Tables_list:
            load_data_to_snowflake_stg(i['STG_TABLES'], i['FILENAMES'])
        batch_id = get_batch_id()
        for k in Tables_list:
            Insert_data_to_snowflake(i['STG_TABLES'], i['TABLES'], batch_id)
    else:
        print("the flag is false")


trigger_anaplan_export_on_flag = PythonOperator(
    task_id='trigger_anaplan_export', python_callable=trigger_anaplan_export,
    op_kwargs={
        'filename': 'img/reports/capital_allocation/'
        'CapAllocationExportToSnowflakeFlag.csv'},
    dag=dag
)


start_load = DummyOperator(
    task_id='start_load',
    dag=dag
)


end_load = DummyOperator(
    task_id='end_load',
    dag=dag
)

start_load >> trigger_anaplan_export_on_flag >> end_load
