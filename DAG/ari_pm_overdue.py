#########################################################################
# The Airflow DAG is used to orchestrate the ARI PIPELINE for PM Overdue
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
    'ari-pm-overdue-dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 1 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


# get the snowflake authentication information:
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
    env = Variable.get("env")
    account_num = get_account_num(env)
    config_bucket_name = f"datalake-jobs-code-{env}-us-east-1-{account_num}-invh"
    # Get Config File Information
    config_file = 'dna-datalake-airflow/dag/ari-config.txt'
    config_obj = s3_bucket.get_object(
        Bucket=config_bucket_name,
        Key=config_file
    )
    config_df = pd.read_csv(BytesIO(config_obj['Body'].read()), sep="|")

    return config_df


def load_vehicle_rz_data():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'ARI_VEHICLE', params['schema'],
                      dag.dag_id, 'load_vehicle_rz_data')
        # delete old record from RZ Table
        sql1 = "delete from "+params['database'] + \
            "."+params['schema']+".ARI_VEHICLE"
        snowflake_cur.execute(sql1)
        # insert new data into RZ Table
        vehicle_param_filename = ("vehicle_data_"+datetime.now().strftime('%Y%m%d%H')+".json")
        sql2 = (
            "copy into " + params['database'] + "." + params['schema'] +
            ".ARI_VEHICLE from (select $1:lesseeCode::varchar," +
            "$1:ariVehicleNumber::varchar,* " +
            ",CURRENT_TIMESTAMP(),$1:odometerDate::varchar " + "from @" +
            params['database'] + "." + params['schema'] +
            ".STG_ARI_DNA/vehicle_data/" + vehicle_param_filename +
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


# Compare Vehicle RZ data with new data
def compare_vehicle_rz_to_s3():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        task_id = 'compare_vehicle_data_task'
        cursor = SnowflakeCursor(params)
        s.start_s3_audit('ARI_VEHICLE', params['schema'],
                         dag.dag_id, task_id)
        # fetch columns from config file
        vehicle_extract_id = 'ari-vehicle'
        config_df = get_config_df(params['env'])
        vehicle_config_columns = config_df[config_df.API ==
                                           vehicle_extract_id].values.tolist()
        vehicle_compare_columns = vehicle_config_columns[0][1].split(",")
        vehicle_columns = vehicle_config_columns[0][2].split(",")
        cursor.execute(
            "select ARIVEHICLENUMBER,ODOMETERDATE from " +
            params['database'] + "." + params['schema'] + ".ARI_VEHICLE")
        # query_id = cursor.sfqid
        # cursor.get_results_from_sfqid(query_id)
        results = cursor.fetchall()
        df_snf = pd.DataFrame(
            results, columns=vehicle_compare_columns
        )
        vehicle_param_filename = ("vehicle_data_"+datetime.now().strftime('%Y%m%d%H')+".json")
        filename = 'ari-data/vehicle_data/'+vehicle_param_filename
        s3 = boto3.client('s3', region_name='us-east-1')
        bucket = "datalake-data-and-analytics-{}-invh".format(params['env'])
        fileobj = s3.get_object(
            Bucket=bucket,
            Key=filename
        )
        new_columns = [
            'lesseeCode',
            'ariVehicleNumber',
            'clientVehicleNumber',
            'vin',
            'status',
            'assignedStatus',
            'division',
            'prefix',
            'clientData1',
            'clientData2',
            'clientData3',
            'clientData4',
            'clientData5',
            'clientData6',
            'clientData7',
            'driverClass',
            'exec',
            'auxData1',
            'auxData2',
            'auxData3',
            'auxData4',
            'auxData5',
            'auxData6',
            'auxData7',
            'auxData8',
            'auxData9',
            'auxData10',
            'auxData11',
            'auxData12',
            'auxData13',
            'auxData14',
            'auxDate1',
            'auxDate2',
            'auxDate3',
            'auxDate4',
            'firstName',
            'lastName',
            'email',
            'cellPhone',
            'workPhone',
            'workPhoneExtension',
            'homePhone',
            'addressLine1',
            'addressLine2',
            'addressLine3',
            'city',
            'stateProvince',
            'zipPostalCode',
            'modelYear',
            'makeVin',
            'makeClient',
            'modelVin',
            'modelClient',
            'engineType',
            'driveline',
            'series',
            'fuelType',
            'fuelTypeDescription',
            'fuelCapacity',
            'odometer',
            'odometerDate',
            'hourMeter',
            'hourMeterDate',
            'licensePlate',
            'tagStateProvince',
            'plateType',
            'renewalDate',
            'assetType',
            'assetSubType',
            'orderType',
            'deliveryDate',
            'onRoadDate',
            'outOfServiceDate',
            'soldDate',
            'soldAmount',
            'saleOdometer',
            'capCost',
            'gvwr',
            'gcwr',
            'curbWeight',
            'registeredVehicleWeight',
            'vendor',
            'leaseTerm',
            'monthsBilled',
            'monthsInService',
            'remainingBookValue',
            'telematicsDeviceId',
            'telematicsDeviceModel',
            'telematicsDeviceVendor',
            'orderReceivedDate',
            'orderPlacedDate',
            'scheduledProductionDate',
            'deliveryPaperMailed',
            'shipDate',
            'deliveredToDealerDate',
            'notifiedOfDelivery',
            'upfitInvoiceDate',
            'titleLocation',
            'titleOwnerLessor',
            'fuelTypeCode',
            'fuelMeasureType'
        ]

        filedata = fileobj['Body'].read()
        df = pd.read_json(BytesIO(filedata))
        if df.empty:
            logging.info('empty file')
            s.s3_success_audit(0)
        else:
            df = df.reindex(columns=new_columns)
            df[vehicle_compare_columns] = df[vehicle_compare_columns].astype(
                str)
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
                df, df_snf, left_on=vehicle_compare_columns,
                right_on=vehicle_compare_columns,
                how='left', indicator='Exist')
            df3 = df3.loc[df3['Exist'] != 'both']
            df4 = df3.drop(['Exist'], axis=1)
            df4.columns = vehicle_columns
            df4.to_sql('ARI_VEHICLE', con=engine,
                       if_exists='append', index=False)
            load_vehicle_rz_data()
            s.s3_success_audit(len(df4))
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# Load PM REMINDER data into RZ
def load_pm_rz_data():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'ARI_PM_REMINDERS', params['schema'],
                      dag.dag_id, 'load_pm_rz_data')
        # delete old record from RZ Table
        sql1 = "delete from "+params['database'] + \
            "."+params['schema']+".ARI_PM_REMINDERS"
        snowflake_cur.execute(sql1)

        # insert new data into RZ Table
        pm_param_filename = "pm_reminders_data_" + \
            datetime.now().strftime('%Y%m%d%H')+".json"
        sql2 = (
            "copy into " + params['database'] + "." + params['schema'] +
            ".ARI_PM_REMINDERS from (select $1:lesseeCode::varchar," +
            "$1:ariVehicleNumber::varchar,* " +
            ",CURRENT_TIMESTAMP(),$1:currentOdometer::varchar " + "from @" +
            params['database'] + "." + params['schema'] +
            ".STG_ARI_DNA/pm_data/" + pm_param_filename +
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


# Compare PM REMINDER RZ data with new data
def compare_pm_rz_to_s3():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        task_id = 'compare_pm_data_task'
        cursor = SnowflakeCursor(params)
        s.start_s3_audit('ARI_PM_REMINDERS', params['schema'],
                         dag.dag_id, task_id)
        # fetch columns from config file
        pm_extract_id = 'ari-pm'
        config_df = get_config_df(params['env'])
        pm_config_columns = config_df[config_df.API ==
                                      pm_extract_id
                                      ].values.tolist()
        pm_compare_columns = pm_config_columns[0][1].split(
            ",")
        pm_columns = pm_config_columns[0][2].split(",")
        cursor.execute(
            "select ARIVEHICLENUMBER,CURRENTODOMETER from " +
            params['database'] + "." +
            params['schema'] + ".ARI_PM_REMINDERS")
        # query_id = cursor.sfqid
        # cursor.get_results_from_sfqid(query_id)
        results = cursor.fetchall()
        df_snf = pd.DataFrame(
            results, columns=pm_compare_columns
        )
        pm_param_filename = "pm_reminders_data_" + \
            datetime.now().strftime('%Y%m%d%H')+".json"
        filename = 'ari-data/pm_data/'+pm_param_filename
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
            df[pm_compare_columns] = df[pm_compare_columns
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
                df, df_snf, left_on=pm_compare_columns,
                right_on=pm_compare_columns,
                how='left', indicator='Exist')
            df3 = df3.loc[df3['Exist'] != 'both']
            df4 = df3.drop(['Exist'], axis=1)
            df4.columns = pm_columns
            df4.to_sql('ARI_PM_REMINDERS', con=engine,
                       if_exists='append', index=False)
            load_pm_rz_data()
            s.s3_success_audit(len(df4))
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


vehicle_glue_job_task = GlueJobOperator(
    task_id='vehicle_glue_job_task',
    job_name=f"datalake-ari-api-{Variable.get('env')}-invh",
    script_args={
        "--param_filename": ("vehicle_data_"+datetime.now().strftime('%Y%m%d%H')+".json"),
        "--TASK_ID": 'vehicle_glue_job_task',
        "--DAG_ID": dag.dag_id,
        "--table_name": 'ari-api-config',
        "--extract_id": 'ari-vehicle'
    },
    dag=dag, on_failure_callback=email_alert
)
pm_glue_job_task = GlueJobOperator(
    task_id='pm_glue_job_task',
    job_name=f"datalake-ari-api-{Variable.get('env')}-invh",
    script_args={
        "--param_filename": "pm_reminders_data_" + datetime.now().strftime('%Y%m%d%H')+".json",
        "--TASK_ID": 'pm_glue_job_task',
        "--DAG_ID": dag.dag_id,
        "--table_name": 'ari-api-config',
        "--extract_id": 'ari-pm'
    },
    dag=dag, on_failure_callback=email_alert
)

compare_vehicle_data_task = PythonOperator(
    task_id='compare_vehicle_data_task',
    python_callable=compare_vehicle_rz_to_s3,
    dag=dag, on_failure_callback=email_alert
)

compare_pm_data_task = PythonOperator(
    task_id='compare_pm_data_task',
    python_callable=compare_pm_rz_to_s3,
    dag=dag, on_failure_callback=email_alert
)

vehicle_glue_job_task >> compare_vehicle_data_task
compare_vehicle_data_task >> pm_glue_job_task
pm_glue_job_task >> compare_pm_data_task
