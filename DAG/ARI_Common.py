#########################################################################
# The Airflow DAG is used to orchestrate the ARI PIPELINE
# DAG is Scheduled daily and triggers the glue job
# After glue job finished, the DAG compares new data with Snowlake Table
# The Data which are new will be lodaed into Snowflake Table.
#########################################################################
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor, get_snowflake_engine
import boto3
import logging
import pandas as pd
from datetime import datetime
from datetime import timedelta
from custom.common.email_alert import email_alert
from io import BytesIO
from airflow.models import Variable
from custom.common.aws_utility import aws_utility

default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'ari-common-dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


# get the snowflake authentication information
def get_snowflake_info():
    logging.info('Getting env info')
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
    env_value = Variable.get("env")

    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    env_var = {
        'env': env_value,
        'snf_account': ssm_params.get('/users/snowflake/account'),
        'snf_user': ssm_params.get('/users/snowflake/account/user')
    }

    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'NATIONAL_RTM'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
        env_var['database_tz'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
        env_var['database_tz'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_RZ'
        env_var['database_tz'] = 'DEV_TZ'

    params = {'snowflake_user': env_var['snf_user'],
              'account': env_var['snf_account'],
              'warehouse': env_var['warehouse'],
              'database': env_var['database'],
              'database_tz': env_var['database_tz'],
              'schema': env_var['schema'],
              'snowflake_role': f"svc_{env_value}_etl_role",
              'env': env_var['env']
              }

    return params


def get_account_num(env):
    if env == 'dev':
        account_num = '763084030621'
    elif env == 'qa':
        account_num = '299007251600'
    elif env == 'prod':
        account_num = '872385779608'

    return account_num


def get_config_df(env):
    # Get S3 Bucket Info
    s3_bucket = boto3.client('s3', region_name='us-east-1')
    params = get_snowflake_info()
    account_num = get_account_num(params['env'])
    config_bucket_name = f"datalake-jobs-code-{env}-us-east-1-{account_num}-invh"
    # Get Config File Information
    config_file = 'dna-datalake-airflow/dag/ari-config.txt'
    config_obj = s3_bucket.get_object(
        Bucket=config_bucket_name,
        Key=config_file
    )
    config_df = pd.read_csv(BytesIO(config_obj['Body'].read()), sep="|")

    return config_df


# Load fuel data into RZ:
def load_fuel_rz_data():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'ARI_FUEL', params['schema'],
                      dag.dag_id, 'load_fuel_rz_data')
        # delete old record from RZ Table
        sql1 = "delete from "+params['database'] + \
            "."+params['schema']+".ARI_FUEL"
        snowflake_cur.execute(sql1)
        # insert new data into RZ Table
        fuel_param_filename = "fuel_data_"+datetime.now().strftime('%Y%m%d%H')+".json"
        sql2 = (
            "copy into " + params['database'] + "." + params['schema'] +
            ".ARI_FUEL from (select $1:lesseeCode::varchar," +
            "$1:ariVehicleNumber::varchar,* " +
            ",CURRENT_TIMESTAMP(),$1:transactionDate::varchar " + "from @" +
            params['database'] + "." + params['schema'] +
            ".STG_ARI_DNA/fuel_data/" + fuel_param_filename +
            ") FILE_FORMAT = ( FORMAT_NAME =  " + params['database'] + "." +
            params['schema'] + ".ARI_JSON_RAWDATA);"
        )
        logging.info(sql2)
        snowflake_cur.execute(sql2)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# Compare Fuel RZ data with new data
def compare_fuel_rz_to_s3():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        task_id = 'compare_fuel_data_task'
        cursor = SnowflakeCursor(params)
        s.start_s3_audit('ARI_FUEL', params['schema'],
                         dag.dag_id, task_id)
        # fetch columns from config file
        fuel_extract_id = 'ari-fuel'
        config_df = get_config_df(params['env'])
        fuel_config_columns = config_df[config_df.API ==
                                        fuel_extract_id].values.tolist()
        fuel_compare_columns = fuel_config_columns[0][1].split(",")
        fuel_columns = fuel_config_columns[0][2].split(",")
        cursor.execute(
            "select ARIVEHICLENUMBER,TRANSACTIONDATE from " +
            params['database'] + "." + params['schema'] + ".ARI_FUEL")
        # query_id = cursor.sfqid
        # cursor.get_results_from_sfqid(query_id)
        results = cursor.fetchall()
        df_snf = pd.DataFrame(
            results, columns=fuel_compare_columns
        )
        fuel_param_filename = "fuel_data_"+datetime.now().strftime('%Y%m%d%H')+".json"
        filename = 'ari-data/fuel_data/'+fuel_param_filename
        s3 = boto3.client('s3', region_name='us-east-1')
        bucket = "datalake-data-and-analytics-{}-invh".format(params['env'])
        fileobj = s3.get_object(
            Bucket=bucket,
            Key=filename
        )
        filedata = fileobj['Body'].read()
        df = pd.read_json(BytesIO(filedata))
        if df.empty:
            logging.info('empty file')
            s.s3_success_audit(0)
        else:
            df[fuel_compare_columns] = df[fuel_compare_columns].astype(str)
            engine = get_snowflake_engine({
                "snowflake_user": params['snowflake_user'],
                "account": params['account'],
                "warehouse": params['warehouse'],
                "database": params['database_tz'],
                "schema": params['schema'],
                "snowflake_role": params['snowflake_role']
            })
            logging.info(engine)

            df3 = pd.merge(
                df, df_snf, left_on=fuel_compare_columns,
                right_on=fuel_compare_columns,
                how='left', indicator='Exist')
            df3 = df3.loc[df3['Exist'] != 'both']
            df4 = df3.drop(['Exist'], axis=1)
            df4.columns = fuel_columns
            df4.to_sql('ARI_FUEL', con=engine, if_exists='append', index=False)
            load_fuel_rz_data()
            s.s3_success_audit(len(df4))
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# Load maintenance data into RZ
def load_maintenance_rz_data():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'ARI_MAINTENANCE', params['schema'],
                      dag.dag_id, 'load_maintenance_rz_data')
        # delete old record from RZ Table
        sql1 = "delete from "+params['database'] + \
            "."+params['schema']+".ARI_MAINTENANCE"
        snowflake_cur.execute(sql1)

        # insert new data into RZ Table
        maintenance_param_filename = "maintenance_data_" + datetime.now().strftime('%Y%m%d%H')+".json"
        sql2 = (
            "copy into " + params['database'] + "." + params['schema'] +
            ".ARI_MAINTENANCE from (select $1:lesseeCode::varchar," +
            "$1:ariVehicleNumber::varchar,* " +
            ",CURRENT_TIMESTAMP(),$1:billPaidDate::varchar " + "from @" +
            params['database'] + "." + params['schema'] +
            ".STG_ARI_DNA/maintenance_data/" + maintenance_param_filename +
            ") FILE_FORMAT = ( FORMAT_NAME =  " + params['database'] + "." +
            params['schema'] + ".ARI_JSON_RAWDATA);"
        )
        logging.info(sql2)
        snowflake_cur.execute(sql2)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# Compare Maintenance RZ data with new data
def compare_maintenance_rz_to_s3():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        task_id = 'compare_maintenance_data_task'
        cursor = SnowflakeCursor(params)
        s.start_s3_audit('ARI_Maintenance', params['schema'],
                         dag.dag_id, task_id)
        # fetch columns from config file
        maintenance_extract_id = 'ari-maintenance'
        config_df = get_config_df(params['env'])
        maintenance_config_columns = config_df[config_df.API ==
                                               maintenance_extract_id
                                               ].values.tolist()
        maintenance_compare_columns = maintenance_config_columns[0][1].split(
            ",")
        maintenance_columns = maintenance_config_columns[0][2].split(",")
        cursor.execute(
            "select ARIVEHICLENUMBER,BILLPAIDDATE from " +
            params['database'] + "." +
            params['schema'] + ".ARI_MAINTENANCE")
        # query_id = cursor.sfqid
        # cursor.get_results_from_sfqid(query_id)
        results = cursor.fetchall()
        df_snf = pd.DataFrame(
            results, columns=maintenance_compare_columns
        )
        maintenance_param_filename = "maintenance_data_" + datetime.now().strftime('%Y%m%d%H')+".json"
        filename = 'ari-data/maintenance_data/'+maintenance_param_filename
        s3 = boto3.client('s3', region_name='us-east-1')
        bucket = "datalake-data-and-analytics-{}-invh".format(params['env'])
        fileobj = s3.get_object(
            Bucket=bucket,
            Key=filename
        )
        new_columns = ['lesseeCode', 'ariVehicleNumber', 'clientVehicleNumber',
                       'vin', 'odometer', 'hourMeter', 'poNumber', 'vendorId',
                       'vendorName', 'vendorAddressLine1',
                       'vendorAddressLine2', 'vendorCity',
                       'vendorStateProvince', 'vendorZipPostalCode',
                       'customerPoNumber',
                       'invoiceNumber', 'invoiceDate', 'repairDate', 'poDate',
                       'billPaidDate', 'poDetailsId', 'poTotalLineCost',
                       'quantity', 'cost', 'type',
                       'complaint', 'cause', 'ataCode', 'ataDescription',
                       'vendorType',
                       'division', 'prefix', 'clientData1', 'clientData2',
                       'clientData3',
                       'clientData4', 'clientData5', 'clientData6',
                       'clientData7',
                       'driverClass', 'exec', 'auxData1', 'auxData2',
                       'auxData3',
                       'auxData4', 'auxData5', 'auxData6', 'auxData7',
                       'auxData8',
                       'auxData9', 'auxData10',
                       'auxData11', 'auxData12', 'auxData13', 'auxData14',
                       'auxDate1',
                       'auxDate2', 'auxDate3', 'auxDate4', 'firstName',
                       'lastName',
                       'parentVendor',
                       'record_id']
        filedata = fileobj['Body'].read()
        df = pd.read_json(BytesIO(filedata))
        if df.empty:
            logging.info('empty file')
            s.s3_success_audit(0)
        else:
            df = df.reindex(columns=new_columns)
            df[maintenance_compare_columns] = df[maintenance_compare_columns
                                                 ].astype(str)
            engine = get_snowflake_engine({
                "snowflake_user": params['snowflake_user'],
                "account": params['account'],
                "warehouse": params['warehouse'],
                "database": params['database_tz'],
                "schema": params['schema'],
                "snowflake_role": params['snowflake_role']
            })
            logging.info(engine)
            df3 = pd.merge(
                df, df_snf, left_on=maintenance_compare_columns,
                right_on=maintenance_compare_columns,
                how='left', indicator='Exist')
            df3 = df3.loc[df3['Exist'] != 'both']
            df4 = df3.drop(['Exist'], axis=1)
            df4.columns = maintenance_columns
            df4.to_sql('ARI_MAINTENANCE', con=engine,
                       if_exists='append', index=False)
            load_maintenance_rz_data()
            s.s3_success_audit(len(df4))
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


fuel_glue_job_task = GlueJobOperator(
    task_id='fuel_glue_job_task',
    job_name="datalake-ari-api-{}-invh".format(get_snowflake_info()['env']),
    script_args={
        "--param_filename": "fuel_data_"+datetime.now().strftime('%Y%m%d%H')+".json",
        "--TASK_ID": 'fuel_glue_job_task',
        "--DAG_ID": dag.dag_id,
        "--table_name": 'ari-api-config',
        "--extract_id": 'ari-fuel'
    },
    dag=dag, on_failure_callback=email_alert
)
maintenance_glue_job_task = GlueJobOperator(
    task_id='maintenance_glue_job_task',
    job_name="datalake-ari-api-{}-invh".format(get_snowflake_info()['env']),
    script_args={
        "--param_filename": "maintenance_data_" + datetime.now().strftime('%Y%m%d%H')+".json",
        "--TASK_ID": 'maintenance_glue_job_task',
        "--DAG_ID": dag.dag_id,
        "--table_name": 'ari-api-config',
        "--extract_id": 'ari-maintenance'
    },
    dag=dag, on_failure_callback=email_alert
)

compare_fuel_data_task = PythonOperator(
    task_id='compare_fuel_data_task',
    python_callable=compare_fuel_rz_to_s3,
    dag=dag, on_failure_callback=email_alert
)

compare_maintenance_data_task = PythonOperator(
    task_id='compare_maintenance_data_task',
    python_callable=compare_maintenance_rz_to_s3,
    dag=dag, on_failure_callback=email_alert
)
fuel_glue_job_task >> compare_fuel_data_task
compare_fuel_data_task >> maintenance_glue_job_task
maintenance_glue_job_task >> compare_maintenance_data_task
