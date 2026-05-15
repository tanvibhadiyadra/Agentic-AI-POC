from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import logging
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from datetime import datetime, timedelta
import pytz
from custom.common.email_alert import email_alert
from airflow.models import Variable
from custom.common.aws_utility import aws_utility


default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 3,
    'retry_delay': timedelta(minutes=30)
}


dag = DAG(
    'ringcentral-analytics-dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 5 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=150),
    on_failure_callback=email_alert
)


def get_snowflake_info():

    logging.info('Getting env info')
    env_value = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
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
    env_var['schema'] = 'RINGCENTRAL'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
        env_var['database_audit'] = 'QA_AUDIT'
        env_var['stage'] = 'STG_RINGCENTRAL_DNA'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
        env_var['database_audit'] = 'PROD_AUDIT'
        env_var['stage'] = 'STG_RINGCENTRAL_DNA'
    else:
        env_var['database'] = 'DEV_RZ'
        env_var['database_audit'] = 'DEV_AUDIT'
        env_var['stage'] = 'STG_RINGCENTRAL_DNA'
    return env_var


def get_snowflake_params():
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database_audit'],
              'schema': 'public',
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role",
              'env': sf_secret['env']
              }
    return sf_secret, params


def get_watermrk_task():
    sf_secret = get_snowflake_params()[0]
    params = get_snowflake_params()[1]
    # conn = sf.connect(
    #     user=sf_secret['snf_user'],
    #     password=sf_secret['snf_key'],
    #     account=sf_secret['snf_account'],
    #     warehouse=sf_secret['warehouse'],
    #     database=sf_secret['database_audit'],
    #     schema='PUBLIC',
    #     role=f"svc_{sf_secret['env']}_etl_role"
    # )
    cursor = SnowflakeCursor(params)
    cursor.execute(
        "select watermark_value  as last_update_date from " +
        sf_secret['database_audit'] +
        ".public.WATERMARK_TABLE where JOB_NAME = 'RINGCENTRAL_TIMELINE' " +
        "and WATERMARK_LABEL = 'last_update_date'")
    # query_id = cursor.sfqid
    # cursor.get_results_from_sfqid(query_id)
    results = cursor.fetchall()

    time_from = results[0][0]
    current_time = datetime.now()
    time_string = current_time.strftime("%Y-%m-%dT%H:%M:%SZ")
    datetime_obj = datetime.strptime(time_string, "%Y-%m-%dT%H:%M:%SZ")
    date_obj = datetime_obj.replace(hour=0, minute=0, second=0, microsecond=0)
    to_time = date_obj - timedelta(hours=23, minutes=59, seconds=59)
    time_to = to_time.strftime("%Y-%m-%dT%H:%M:%SZ")
    update_time = date_obj - timedelta(hours=24)
    last_update_date = update_time.strftime("%Y-%m-%dT%H:%M:%SZ")
    tz = pytz.timezone('America/Chicago')
    insert_time = datetime.now(tz).strftime('%Y-%m-%dT%H:%M:%SZ')
    return last_update_date, insert_time, time_from, time_to


def copy_to_ringcentral():
    sf_secret, params = get_snowflake_params()
    last_update_date = get_watermrk_task()[0]
    insert_time = get_watermrk_task()[1]
    s = snowflake_audit()
    try:
        task_id = 'copy_to_ringcentral_table_task'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'ringcentral', sf_secret['schema'],
                      dag.dag_id, task_id)

        sql = (
            "copy into " + sf_secret['database'] + "." + sf_secret['schema'] +
            ".DAILY_TIMELINE_CALLS from (select *,current_timestamp() " +
            "from @" +
            sf_secret['database'] + "." + sf_secret['schema'] +
            "."+sf_secret['stage'] + "/timeline/ ) FILE_FORMAT = " +
            "( FORMAT_NAME ="+sf_secret['database']+"." +
            sf_secret['schema'] +
            ".RINGCENTRAL_FILEFORMAT);"
        )
        logging.info(sql)
        watermark_sql = (
            "update "+sf_secret['database_audit'] +
            ".public.WATERMARK_TABLE set" +
            " watermark_value = '"+last_update_date +
            "', INSERT_DATETIME =  ' " +
            insert_time+" '  where JOB_NAME = 'RINGCENTRAL_TIMELINE'" +
            " and WATERMARK_LABEL = 'last_update_date';"
        )
        snowflake_cur.execute(sql)
        snowflake_cur.execute(watermark_sql)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


copy_to_ringcentral_table_task = PythonOperator(
    task_id='copy_to_ringcentral_table_task',
    python_callable=copy_to_ringcentral,
    dag=dag, on_failure_callback=email_alert
)


ringcentral_analytics_glue_job_task = GlueJobOperator(
    task_id='ringcentral_analytics_glue_job_task',
    job_name=f'datalake-ringcentral-analytics-{Variable.get("env")}-invh',
    script_args={
        "--time_from": get_watermrk_task()[2],
        "--time_to": get_watermrk_task()[3],
        "--param_file_name": (
            "timeline_data_" +
            datetime.now().strftime('%Y%m%d%H')+".json"
        ),
        "--TASK_ID": 'ringcentral_analytics_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert
)

ringcentral_analytics_glue_job_task >> copy_to_ringcentral_table_task
