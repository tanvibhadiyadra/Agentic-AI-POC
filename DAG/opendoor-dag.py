from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import boto3
import logging
from custom.common.email_alert import email_alert
from airflow.operators.dummy_operator import DummyOperator
from datetime import datetime, timedelta
from custom.common.batch import new_batch
import pytz
from airflow.models import Variable

default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}


today = datetime.now().strftime("%m-%d-%Y")


def get_timestamp():
    current = datetime.now()
    return current.strftime('%Y%m%d%H%M%S')


def get_snowflake_info():
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
    logging.info('Getting env info')
    env_value = Variable.get("env")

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
    env_var['schema'] = 'OPENDOOR'
    env_var['cz_schema'] = 'POLARIS'
    env_var['stage'] = 'STG_OPENDOOR_DATA'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
        env_var['cz_database'] = 'QA_CZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
        env_var['cz_database'] = 'PROD_CZ'
    else:
        env_var['database'] = 'DEV_RZ'
        env_var['cz_database'] = 'DEV_CZ'
    return env_var


# opendoor-lead-s3-ingestion-dev-invh


def copy_to_lead_table(**kwargs):
    task_instance = kwargs['task_instance']
    leads_batch_id = task_instance.xcom_pull(key='OpendoorLeads')
    s = snowflake_audit()
    try:
        task_id = 'copy_to_lead_table_task'
        sf_secret = get_snowflake_info()
        params = {'snowflake_user': sf_secret['snf_user'],
                  'password': sf_secret['snf_key'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': 'sysadmin'
                  }
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'leads', sf_secret['schema'],
                      dag.dag_id, task_id)

        # insert new data into zillow Table

        sql = f"""copy into
        {sf_secret['database'] }.{sf_secret['schema']}.LEADS
            (ID ,
            PRODUCT_TYPE ,
            APN ,
            STREET_ADDRESS ,
            MARKET_NAME ,
            STATE ,
            COUNTY ,
            CITY ,
            UNIT ,
            ZIP_CODE ,
            LATITUDE ,
            LONGITUDE ,
            ESTIMATED_CURRENT_YIELD ,
            TOTAL_LIVING_SQ_FT ,
            INTERIOR_SQ_FT ,
            LOT_SQ_FT ,
            PRIVATE_POOL ,
            ROOF_TYPE ,
            BEDROOMS ,
            BATHROOMS ,
            YEAR_BUILT ,
            PARKING ,
            CARPORT_SPACES ,
            FLOORS ,
            HAS_BACK_YARD_RETAINING_WALL ,
            HAS_GARAGE_CONVERSION ,
            HAS_KNOWN_FOUNDATION_ISSUES ,
            SEWER_TYPE ,
            HAS_SINKHOLE ,
            SOLAR_PANELS_OWNERSHIP ,
            HAS_ADDITION ,
            IS_ADDITION_PERMITTED ,
            HAS_HOA_LEASING_RESTRICTIONS ,
            HOA_NAME ,
            HOA_RULES ,
            HOA_FEE_USD ,
            HOA_FREQUENCY ,
            SCHOOL_DISTRICT_ELEMENTARY ,
            SCHOOL_DISTRICT_HIGH ,
            PROPERTY_TAXES ,
            GATED_COMMUNITY ,
            FLOORING_TYPE ,
            KITCHEN_APPLIANCE_TYPE ,
            KITCHEN_COUNTERTOP ,
            DWELLING_TYPE ,
            PHOTO_URL ,
            OPEN_HOUSES ,
            SHERLOCK_ASSESSMENT ,
            AUCTION_DETAILS ,
            GUIDANCE_PRICE ,
            LISTING_DETAILS ,
            ETL_INSERTED_TIMESTAMP ,
            BATCH_ID
            )
            from ( select $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,
            $21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38,
            $39,$40,$41,$42,$43,$44,$45,$46,$47,$48,$49,$50,$51,
            current_Timestamp() as ETL_INSERTED_TIMESTAMP,
            '{leads_batch_id}' AS BATCH_ID
            from @{sf_secret['database']}.{sf_secret['schema']}.{sf_secret[
                'stage']}/leads/
            ) FILE_FORMAT = ( FORMAT_NAME ={sf_secret['database']}.{sf_secret[
                'schema'] }.OPENDOOR_FILE_FORMAT);"""
        print(sql)
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        s.end_failure_audit(err)
        raise (err)


def start_batch(**kwargs):
    LATZ = pytz.timezone('America/Los_Angeles')
    datetime_la = datetime.now(LATZ)
    batch = new_batch('OpendoorLeads', datetime_la, datetime_la, 1)
    kwargs['ti'].xcom_push(key='OpendoorLeads', value=batch.get('batch_id'))


with DAG('opendoor-polaris-api-workflow',
         catchup=False,
         schedule_interval='0 */6 * * *',
         max_active_runs=1,
         on_failure_callback=email_alert,
         dagrun_timeout=timedelta(minutes=60),
         default_args=default_args) as dag:

    start = DummyOperator(task_id="start_dag", dag=dag)
    end = DummyOperator(task_id="end_dag", dag=dag)

    copy_to_lead_table_task = PythonOperator(
        task_id='copy_to_lead_table_task',
        python_callable=copy_to_lead_table,
        dag=dag
    )

    opendoor_api_glue_job = GlueJobOperator(
        task_id='opendoor_api_glue_job',
        job_name=f'opendoor-lead-s3-ingestion-{Variable.get("env")}-invh',
        script_args={
            "--TASK_ID": 'opendoor_api_glue_job',
            "--DAG_ID": dag.dag_id
        },
        dag=dag
    )
    start_opendoor_batch = PythonOperator(
        task_id='start_opendoor_batch',
        python_callable=start_batch,
        op_kwargs={'batch_key': 'response'},
        provide_context=True, dag=dag
    )

    start >> opendoor_api_glue_job >> start_opendoor_batch
    start_opendoor_batch >> copy_to_lead_table_task
    copy_to_lead_table_task >> end
