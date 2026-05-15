from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from custom.common.email_alert import email_alert
from datetime import date, timedelta, datetime
from custom.common.batch import new_batch
import traceback
import json
from custom.operator.dbt.DBTOperator import DBTOperator
import pandas as pd
from io import BytesIO
from airflow.models import Variable
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

current_datetime = datetime.now()
end_date = current_datetime.strftime("%Y-%m-%d 00:00:00")

dag = DAG(
    'apartmentsdotcom-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 13 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert,
    params={
        'apartmentsdotcom': f'''{{
            "id": "ApartmentsDotCom",
            "start_window": null,
            "end_window": \"{end_date}\",
            "window": 2,
            "run_date": \"{date.today().strftime('%Y-%m-%d')}\"
        }}'''}
)

# initializing audit class


run_date = date.today().strftime('%Y-%m-%d')
run_date_folder = f'run_date={run_date}'


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    # env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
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

    dbt_token_param = ssm_client.get_parameter(
        Name='/dbt/token', WithDecryption=True)
    dbt_token_value = dbt_token_param.get('Parameter').get('Value')

    dbt_account_param = ssm_client.get_parameter(
        Name='/dbt/account_id', WithDecryption=True)
    dbt_account_value = dbt_account_param.get('Parameter').get('Value')
    dbt_account_id = int(dbt_account_value)

    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value,
               'dbt_token_value': dbt_token_value, 'dbt_account_id': dbt_account_id}
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'APARTMENTSDOTCOM'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    return env_var


def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


def handle_error(context):
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.info(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    try:
        error_json_object = json.dumps(
            ''.join(
                traceback.format_exception(
                    etype=type(exception),
                    value=exception, tb=exception.__traceback__)).strip())
        logging.info(error_json_object)
        file_name = (
            f"apartmentsdotcom/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def read_s3_file(latest_file):
    s3 = boto3.client('s3')
    file_content = s3.get_object(Bucket=bucket_name, Key=latest_file)['Body'].read()

    df = pd.read_csv(BytesIO(file_content))
    min_date = df['Date'].min()
    max_date = df['Date'].max()
    logging.info(f'min_date: {min_date}')
    logging.info(f'max_date: {max_date}')
    return min_date, max_date


def get_latest_file_from_s3():
    s3 = boto3.client('s3')
    try:
        response = s3.list_objects_v2(Bucket=bucket_name, Prefix=folder_path)
        files = response.get('Contents', [])
        sorted_files = sorted(files, key=lambda x: x['LastModified'], reverse=True)

        if sorted_files:
            # Get the latest file
            latest_file = sorted_files[0]
            logging.info(latest_file['Key'])
            return latest_file['Key']
        else:
            return None
    except Exception as e:
        logging.error(f"An error occurred: {e}")
        return None


"""
def start_batch(**kwargs):
    latest_file = get_latest_file_from_s3()
    start_date, end_date = read_s3_file(latest_file)

    batch = new_batch('ApartmentsDotCom', datetime.strptime(str(start_date), "%Y%m%d"), datetime.strptime(str(end_date), "%Y%m%d"), 1)
    kwargs['ti'].xcom_push(key='ApartmentsDotCom', value=batch.get('batch_id'))
"""

window = Variable.get("apartmentsdotcom_days_window")


def start_batch(batch_key, **kwargs):
    info = {
        "apartmentsdotcom": "ApartmentsDotCom"
    }
    batch_info = kwargs['dag_run'].conf.get(batch_key)
    if batch_info is None:
        batch = new_batch(info.get(batch_key), None, end_date, int(window))
        kwargs['ti'].xcom_push(key=info.get(batch_key), value=batch.get('batch_id'))
    else:
        batch_info = json.loads(batch_info)
        batch = new_batch(batch_info.get('id'), batch_info.get('start_window'), batch_info.get('end_window'), batch_info.get('window'))
        kwargs['ti'].xcom_push(key=batch_info.get('id'), value=batch.get('batch_id'))
    kwargs['ti'].xcom_push(key='start_window', value=str(datetime.strptime(str(batch.get('start_timestamp')), '%Y-%m-%d %H:%M:%S').strftime('%Y%m%d')))
    kwargs['ti'].xcom_push(key='end_window', value=str(datetime.strptime(str(batch.get('end_timestamp')), '%Y-%m-%d %H:%M:%S').strftime('%Y%m%d')))


def load_apartments_listings_data_to_snowflake(**kwargs):
    task_instance = kwargs['task_instance']
    apartments_batch_id = task_instance.xcom_pull(key='ApartmentsDotCom')
    logging.info('Starting copy Apartments.com data from S3 to snowflake')
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'load_listings_snowflake_task'
    s = snowflake_audit()
    s.start_audit(cursor, 'listings',
                  sf_secret['schema'], dag.dag_id, task_id)
    batch_info = kwargs['dag_run'].conf.get("apartmentsdotcom")
    if batch_info is not None:
        batch_info = json.loads(batch_info)
        run_date = batch_info.get('run_date')
        run_date_folder = f'run_date={run_date}'
    else:
        run_date = date.today().strftime('%Y-%m-%d')
        run_date_folder = f'run_date={run_date}'

    sql_query = f"""
        COPY INTO {sf_secret['database']}.{sf_secret['schema']}.LISTINGS_METRICS
        (LISTINGID, LISTINGADDRESS, LISTINGCITY, LISTINGSTATE, LISTINGZIPCODE, LISTINGTYPE, DATE, INVHLISTINGID, IMPRESSIONS, LEADS, MEDIA, IMPRESSIONS2, DETAILSPAGE, VIDEOVIEWS, VIEWS360, PHONELEADS, EMAILLEADS, PROPERTYWEBSITELINKS,PREMIUM_START,BASIC_START,LISTING_FULL_ADDRESS,BATCH_ID, ETL_INSERTED_TIMESTAMP)
        FROM (
            SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,
            $16,$17,$18,$19,$20,$21,'{apartments_batch_id}' AS BATCH_ID,current_Timestamp() as "ETL_INSERTED_TIMESTAMP"
            FROM @{sf_secret['database']}.{sf_secret['schema']}.STG_APPARTMENTSDOTCOM_DATA/listings/{run_date_folder}/
        )
        ON_ERROR = CONTINUE
        FILE_FORMAT = (FORMAT_NAME = '{sf_secret['database']}.{sf_secret['schema']}.APPARTMENTSDOTCOM_FILE_FORMAT');
    """

    logging.info(sql_query)
    cursor.execute(sql_query)
    res = cursor.fetchall()
    s.end_success_audit(res)
    cursor.close()


env = Variable.get("env")
account_id = Variable.get("account_id")

apartments_listings_glue_job_name = f'sftp-to-s3-download-{env}-invh'

bucket_name = f'datalake-data-and-analytics-{env}-invh'
folder_path = f'apartmentsdotcom/listings/{run_date_folder}/'

apartments_listings_glue_job_task = GlueJobOperator(
    task_id='apartments_listings_glue_job_task',
    job_name=apartments_listings_glue_job_name,
    script_args={
        "--TASK_ID": 'apartments_listings_glue_job_task',
        "--DAG_ID": dag.dag_id,
        "--config_file_path": f'datalake-jobs-code-{env}-us-east-1-{account_id}-invh/dna-datalake-glue/appartmentdotcom/apartment_config.json',
        "--source": "apartments",
        "--get_latest_file": '0'
    },
    dag=dag, on_failure_callback=handle_error
)

load_listings_snowflake_task = PythonOperator(
    task_id='load_listings_snowflake_task',
    python_callable=load_apartments_listings_data_to_snowflake,
    dag=dag, on_failure_callback=handle_error
)

start_apartments_batch = PythonOperator(
    task_id='start_apartments_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'apartmentsdotcom'},
    provide_context=True, on_failure_callback=handle_error, dag=dag
)

dbt_job_task = DBTOperator(
    task_id='trigger_dbt_job',
    job_name=f"apartmentsdotcom-job-{env}-invh",
    steps_override=[
        '''dbt run --select "rcz_apartmentsdotcom_listings tz_listings_metrics" --vars '{"apartmentsdotcom_listing_batch_id": "{{ ti.xcom_pull(key="ApartmentsDotCom")}}","apartmentsdotcom_report_startdate": "{{ ti.xcom_pull(key="start_window")}}", "apartmentsdotcom_report_enddate": "{{ ti.xcom_pull(key="end_window")}}", "syndication_data_source": "apartments.com"}' '''],
    dag=dag, timeout=5400, check_interval=120, on_failure_callback=handle_error)

run_cz_syndication_metrics_workflow = TriggerDagRunOperator(
    task_id="cz_syndication_metrics_workflow",
    trigger_dag_id="cz-syndication-metrics-workflow",
    conf={
        "source": "apartments.com",
        "batch_id": "{{ti.xcom_pull(key='ApartmentsDotCom')}}"
    },
    dag=dag
)

start_apartments_batch >> apartments_listings_glue_job_task >> load_listings_snowflake_task >> dbt_job_task >> run_cz_syndication_metrics_workflow
