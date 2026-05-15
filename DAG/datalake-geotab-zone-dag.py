from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
import logging
import pandas as pd
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from datetime import datetime, timedelta
import pytz
from custom.common.email_alert import email_alert
import io
from airflow.models import Variable
from custom.common.aws_utility import aws_utility
from custom.common.batch import new_batch
import json
import traceback
from custom.operator.dbt.DBTOperator import DBTOperator

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'email_on_retry': False,
    'email_on_failure': True
}


dag = DAG(
    'geotab-zone-dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    on_failure_callback=email_alert
)


# get snowflake info:
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')
    logging.info('Getting env info')
    env_value = Variable.get("env")
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client,
                                                    '/users/snowflake/')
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
        env_var['database_audit'] = 'QA_AUDIT'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
        env_var['database_tz'] = 'PROD_TZ'
        env_var['database_audit'] = 'PROD_AUDIT'
    else:
        env_var['database'] = 'DEV_RZ'
        env_var['database_tz'] = 'DEV_TZ'
        env_var['database_audit'] = 'DEV_AUDIT'

    params_rtm = {'snowflake_user': env_var['snf_user'],
                  'account': env_var['snf_account'],
                  'warehouse': env_var['warehouse'],
                  'database': env_var['database'],
                  'database_tz': env_var['database_tz'],
                  'database_audit': env_var['database_audit'],
                  'schema': env_var['schema'],
                  'snowflake_role': f"svc_{env_value}_etl_role",
                  'env': env_var['env']
                  }

    params_pub = {'snowflake_user': env_var['snf_user'],
                  'account': env_var['snf_account'],
                  'warehouse': env_var['warehouse'],
                  'database': env_var['database_audit'],
                  'schema': 'public',
                  'snowflake_role': f"svc_{env_value}_etl_role"
                  }

    return params_rtm, params_pub


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()[0]
    params = {'snowflake_user': sf_secret['snowflake_user'],
              'account': sf_secret['account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['snowflake_role']
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    get_batch_sql = f"CALL {env}_RZ.BATCH.GET_LAST_BATCH_INFO('Geotab Zone');"
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)
    batch = new_batch("Geotab Zone", start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key="Geotab Zone", value=batch.get('batch_id'))


def handle_error(context):
    env = Variable.get("env")
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    exception = context.get('exception')
    ti = context['task_instance']
    logging.info(f"task {ti.task_id} failed in dag {ti.dag_id} ")
    logging.info(exception)
    try:
        error_json_object = json.dumps(
            ''.join(
                traceback.format_exception(
                    type(exception),
                    value=exception, tb=exception.__traceback__)).strip())
        logging.info(error_json_object)
        file_name = (
            f"geotab-zone/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def get_watermark():
    params_rtm = get_snowflake_info()[0]
    params_pub = get_snowflake_info()[1]
    cursor = SnowflakeCursor(params_pub)
    cursor.execute(
        "select watermark_value  as latestVersion from " +
        params_rtm['database_audit'] +
        ".public.WATERMARK_TABLE where JOB_NAME = 'GEOTAB-ZONE-API' " +
        "and WATERMARK_LABEL = 'latestVersion'")
    # query_id = cursor.sfqid
    # cursor.get_results_from_sfqid(query_id)
    results = cursor.fetchall()
    version = results[0][0]

    return version


def load_into_watermark():
    params_rtm = get_snowflake_info()[0]
    params_pub = get_snowflake_info()[1]
    s = snowflake_audit()
    try:
        s3 = boto3.resource('s3')
        cursor = SnowflakeCursor(params_pub)
        s.start_audit(cursor, 'WATERMARK_TABLE', 'public',
                      dag.dag_id, 'load_into_watermark_task')
        bucket = f"datalake-data-and-analytics-{Variable.get('env')}-invh"
        s3_object = 'geotab-data/zone_version/version.txt'
        obj = s3.Object(bucket_name=bucket, key=s3_object)
        response = obj.get()
        data = response['Body'].read()
        latest_version = data.decode()
        logging.info(latest_version)
        tz = pytz.timezone('America/Chicago')
        insert_time = datetime.now(tz).strftime('%Y-%m-%dT%H:%M:%SZ')
        cursor.execute(
            "update "+params_rtm['database_audit'] +
            ".public.WATERMARK_TABLE set watermark_value = '"+latest_version +
            "', INSERT_DATETIME =  ' " +
            insert_time+" '  where JOB_NAME = 'GEOTAB-ZONE-API' " +
            "and WATERMARK_LABEL = 'latestVersion';")
        res = cursor.fetchall()
        s.end_success_audit(res)
        cursor.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


def compare_data(**kwargs):
    try:
        task_instance = kwargs['task_instance']
        batch_id = task_instance.xcom_pull(key='Geotab Zone')
        params_rtm = get_snowflake_info()[0]
        params_pub = get_snowflake_info()[1]
        task_id = 'compare_data_task'
        snowflake_cur = SnowflakeCursor(params_pub)
        cursor = SnowflakeCursor(params_rtm)
        cursor.execute(
            "select ID from "+params_rtm['database']+"." +
            params_rtm['schema']+".GEOTAB_ZONE")
        # query_id = cursor.sfqid
        # cursor.get_results_from_sfqid(query_id)
        results = cursor.fetchall()
        df_snf = pd.DataFrame(results, columns=['ID'])
        # s3 = boto3.client('s3', region_name='us-east-1')
        s3 = aws_utility.create_client('s3')
        bucket = f"datalake-data-and-analytics-{Variable.get('env')}-invh"
        param_file_name = ("geotab_zone_data_" +
                           datetime.now().strftime('%Y%m%d%H')+".json")
        filename = 'geotab-data/ZONE/'+param_file_name
        logging.info(filename)
        fileobj = s3.get_object(
            Bucket=bucket,
            Key=filename
        )
        filedata = fileobj['Body'].read()
        file_like_object = io.BytesIO(filedata)
        df = pd.read_json(file_like_object)
        if df.empty:
            logging.info('empty file')
        else:
            try:
                df2 = df['id']
                df3 = pd.merge(df2, df_snf, left_on=['id'], right_on=[
                               'ID'], how='left', indicator='Exist')
                df3 = df3.loc[df3['Exist'] == 'both']
                match_id = tuple(df3['id'])
                if df3.empty:
                    logging.info('No updated record found')
                else:
                    logging.info(match_id)
                    a = str(match_id)
                    size = len(a)
                    result = a.replace(
                        a[size - 2:], ')') if a[-2] == ',' else a
                    logging.info('result')
                    logging.info(result)
                    cursor.execute(
                        "delete from " + params_rtm['database'] + "." +
                        params_rtm['schema'] + ".GEOTAB_ZONE where ID in" +
                        result)
                param_file_name = (
                    "geotab_zone_data_" +
                    datetime.now().strftime('%Y%m%d%H')+".json"
                )
                s = snowflake_audit()
                s.start_audit(snowflake_cur, 'GEOTAB_ZONE',
                              params_rtm['schema'],
                              dag.dag_id, task_id)
                snowflake_cur.execute(
                    "copy into "+params_rtm['database']+"." +
                    params_rtm['schema']+".GEOTAB_ZONE from (" +
                    "select * ,CURRENT_TIMESTAMP(),$1:id::varchar," +
                    f"'{batch_id}',CURRENT_TIMESTAMP() " +
                    "from @" + params_rtm['database'] +
                    "."+params_rtm['schema'] + ".STG_GEOTAB_DNA/ZONE/" +
                    param_file_name+") FILE_FORMAT = ( FORMAT_NAME =  " +
                    params_rtm['database']+"." +
                    params_rtm['schema']+".GEOTAB_JSON_RAWDATA);"
                )
                res = snowflake_cur.fetchall()
                s.end_success_audit(res)
                snowflake_cur.close()
            except Exception as err:
                logging.info(err)
                s.end_failure_audit(err)
                raise (err)
    except Exception as e:
        logging.info(e)
        raise (e)


start_batch_task = PythonOperator(
    task_id='start_batch_task',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'geotab_zone'},
    provide_context=True,
    on_failure_callback=handle_error,
    dag=dag
)


# Glue job for extracting data, retries added for glue job timeouts and delays
glue_task = GlueJobOperator(
    task_id='zone_glue_job_task',
    job_name=f"datalake-geotab-zone-api-{Variable.get('env')}-invh",
    script_args={
        "--version": get_watermark(),
        "--param_file_name": ("geotab_zone_data_" +
                              datetime.now().strftime('%Y%m%d%H')+".json"),
        "--TASK_ID": 'zone_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert,
    retries=2,
    retry_delay=timedelta(minutes=15)
)

load_into_watermark_task = PythonOperator(
    task_id='load_into_watermark_task',
    python_callable=load_into_watermark,
    dag=dag, on_failure_callback=email_alert
)

compare_task = PythonOperator(
    task_id='compare_data_task',
    python_callable=compare_data,
    dag=dag, on_failure_callback=email_alert
)

run_dbt_task = DBTOperator(
    task_id='geotab_zone_dbt_job',
    job_name=f"geotab-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:geotab_zone --vars '{"geotab_zone_batch_id": "{{ ti.xcom_pull(key="Geotab Zone")}}"}' '''
    ],
    dag=dag, on_failure_callback=email_alert
)

start_batch_task >> glue_task >> compare_task >> load_into_watermark_task >> run_dbt_task
