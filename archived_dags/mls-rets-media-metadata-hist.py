#####################################
# DAG for loading All MLS curated
# data in snowflake TZ database
#####################################

from datetime import timedelta
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
import logging
import boto3
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    dag_id='mls-rets-media-download-hist',
    default_args=default_args,
    catchup=False,
    dagrun_timeout=timedelta(minutes=600),
    max_active_runs=1,
    on_failure_callback=email_alert
)


# Snowflake basic authentication and database detail
def get_snowflake_info(ssm_client):
    logging.info('Getting s env info')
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
    env_var['schema'] = 'MLS'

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
          'snowflake_role': 'sysadmin'
          }
env = sf_secret['env']

mls_media_metadata_hist_glue_task = GlueJobOperator(
    task_id='mls_media_metadata_hist_glue_task',
    job_name=f"mls-media-metadata-hist-{env}-invh",
    script_args={
        "--TASK_ID": 'mls_media_metadata_hist_glue_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert
)


def load_RAW_RETS_MEDIA_METADATA():
    s = snowflake_audit()
    try:
        task_id = 'load_RAW_RETS_MEDIA_METADATA'
        snowflake_cur = SnowflakeCursor(params)
        env_cap_value = sf_secret['database'].split('_')[0]
        s.start_audit(snowflake_cur, 'RAW_RETS_MEDIA_METADATA',
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = """
            copy into {env_cap_value}_RZ.{SCHEMA}.RAW_RETS_MEDIA_METADATA
            from (
            select $1,$2,$3 ,$4 ,CURRENT_TIMESTAMP() from
            @{env_cap_value}_RZ.{SCHEMA}.STG_SDLF_INGESTION/unstructured/media/rets/)
            file_format =( FORMAT_NAME =
            '{env_cap_value}_RZ.{SCHEMA}.MLS_ZIPCODES_FILE_FORMAT')
            """.format(env_cap_value=env_cap_value, SCHEMA=sf_secret['schema'],
                       )

        snowflake_cur.execute(sql)

        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


def load_MLS_MEDIA_METADATA():
    s = snowflake_audit()
    try:
        task_id = 'load_MLS_MEDIA_METADATA'
        snowflake_cur = SnowflakeCursor(params)
        env_cap_value = sf_secret['database'].split('_')[0]
        s.start_audit(snowflake_cur, 'MLS_MEDIA_METADATA',
                      sf_secret['schema'], dag.dag_id, task_id)
        sql = """
            insert into {DB}.{SCHEMA}.MLS_MEDIA_METADATA (
                    LISTINGID,
                    LISTING_DATE,
                    MEDIA_URL,
                    DESCRIPTION,
                    MEDIA_RANK,
                    MARKETPLACE,
                    FEED,
                    FULL_ADDRESS,
                    MODIFICATION_TIMESTAMP
                )
            select DISTINCT
                b.listingid,
                b.listingcontractdate,
                a.url,
                a.description,
                a.media_order,
                b.marketplace,
                b.feed,
                max(b.FULLADDRESS)
                as FULLADDRESS,
                max(b.bridgemodificationtimestamp)
                as ModificationTimestamp
            from {env_cap_value}_RZ.{SCHEMA}.RAW_RETS_MEDIA_METADATA a
                inner join
                {DB}.{SCHEMA}.CURATED_MASTER_MLS_STANDARDIZE_DATA b
                on a.listingkeynumeric = b.listingkeynumeric
            group by 1,2,3,4,5,6,7
            """.format(env_cap_value=env_cap_value, SCHEMA=sf_secret['schema'],
                       DB=sf_secret['database'])

        snowflake_cur.execute(sql)

        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        print(err)
        s.end_failure_audit(err)
        raise (err)


# Start and end dummy task
start = DummyOperator(
    task_id='Start',
    dag=dag
)

end = DummyOperator(
    task_id='End',
    dag=dag
)


load_data_MLS_MEDIA_METADATA = PythonOperator(
    task_id='load_MLS_MEDIA_METADATA',
    python_callable=load_MLS_MEDIA_METADATA,
    dag=dag, on_failure_callback=email_alert)


load_data_RAW_RETS_MEDIA_METADATA = PythonOperator(
    task_id='load_RAW_RETS_MEDIA_METADATA',
    python_callable=load_RAW_RETS_MEDIA_METADATA,
    dag=dag, on_failure_callback=email_alert)


start >> mls_media_metadata_hist_glue_task
mls_media_metadata_hist_glue_task >> load_data_RAW_RETS_MEDIA_METADATA
load_data_RAW_RETS_MEDIA_METADATA >> load_data_MLS_MEDIA_METADATA >> end
