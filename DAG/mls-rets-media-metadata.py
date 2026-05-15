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
from airflow.models import Variable

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    dag_id='mls-rets-media-download',
    default_args=default_args,
    schedule_interval='30 8 * * *',
    catchup=False,
    dagrun_timeout=timedelta(minutes=60),
    max_active_runs=1,
    on_failure_callback=email_alert
)


# Snowflake basic authentication and database detail
def get_snowflake_info():
    logging.info('Getting s env info')
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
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

    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'MLS'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'

    params = {'snowflake_user': env_var['snf_user'],
              'password': env_var['snf_key'],
              'account': env_var['snf_account'],
              'warehouse': env_var['warehouse'],
              'database': env_var['database'],
              'schema': env_var['schema'],
              'snowflake_role': f"svc_{env_value}_etl_role",
              'env': env_var['env']
              }

    return params


mls_media_metadata_daily_glue_task = GlueJobOperator(
    task_id='mls_media_metadata_daily_glue_task',
    # job_name="mls-media-metadata-daily-{}-invh",
    job_name=f"mls-media-metadata-daily-{Variable.get('env')}-invh",
    script_args={
        "--TASK_ID": 'mls_media_metadata_daily_glue_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag, on_failure_callback=email_alert
)


def load_RAW_RETS_MEDIA_METADATA():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        task_id = 'load_RAW_RETS_MEDIA_METADATA'
        snowflake_cur = SnowflakeCursor(params)
        env_cap_value = params['database'].split('_')[0]
        s.start_audit(snowflake_cur, 'RAW_RETS_MEDIA_METADATA',
                      params['schema'], dag.dag_id, task_id)
        sql = """
            copy into {env_cap_value}_RZ.{SCHEMA}.RAW_RETS_MEDIA_METADATA
            from (
            select $1,$2,$3 ,$4 ,CURRENT_TIMESTAMP() from
            @{env_cap_value}_RZ.{SCHEMA}.STG_SDLF_INGESTION_DNA/unstructured/media/rets/)
            file_format =( FORMAT_NAME
            = '{env_cap_value}_RZ.{SCHEMA}.MLS_ZIPCODES_FILE_FORMAT')
            """.format(env_cap_value=env_cap_value, SCHEMA=params['schema'],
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
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        task_id = 'load_MLS_MEDIA_METADATA'
        snowflake_cur = SnowflakeCursor(params)
        env_cap_value = params['database'].split('_')[0]
        s.start_audit(snowflake_cur, 'MLS_MEDIA_METADATA',
                      params['schema'], dag.dag_id, task_id)
        sql_temp = """
            create or replace temp table {DB}.{SCHEMA}.
            TMP_RETS_MLS_MEDIA_DAILY as (
            select DISTINCT b.listingid as ListingId,
                b.listingcontractdate as ListingDate,
                a.url as MediaURL,
                a.description as Description,
                a.media_order as MediaRank,
                b.marketplace,
                b.feed,
                max(b.FULLADDRESS) as FULLADDRESS,
                max(b.bridgemodificationtimestamp) as ModificationTimestamp
            from {env_cap_value}_RZ.{SCHEMA}.raw_rets_media_metadata a
                inner join {DB}.{SCHEMA}.CURATED_MASTER_MLS_STANDARDIZE_DATA b
                on a.listingkeynumeric = b.listingkeynumeric
            WHERE TO_DATE(a.insert_timestamp) >= current_date()-1
            group by 1,2,3,4,5,6,7)
        """.format(env_cap_value=env_cap_value, SCHEMA=params['schema'],
                   DB=params['database'])

        snowflake_cur.execute(sql_temp)

        sql_merge = """
        MERGE INTO {DB}.{SCHEMA}.MLS_MEDIA_METADATA AS trg
        USING (select * from {DB}.{SCHEMA}.TMP_RETS_MLS_MEDIA_DAILY
            ) AS src ON trg.listingid = src.listingid
            AND trg.media_url = src.MediaURL

            WHEN NOT MATCHED THEN
            INSERT (
                    LISTINGID,
                    LISTING_DATE,
                    MEDIA_URL,
                    FULL_ADDRESS,
                    DESCRIPTION,
                    MEDIA_RANK,
                    MARKETPLACE,
                    FEED,
                    MODIFICATION_TIMESTAMP
                )
            VALUES (
                    src.ListingId,
                    src.ListingDate,
                    src.MediaURL,
                    src.FULLADDRESS,
                    src.Description,
                    src.MediaRank,
                    src.MARKETPLACE,
                    src.FEED,
                    src.ModificationTimestamp
                )
        """.format(SCHEMA=params['schema'], DB=params['database'])
        snowflake_cur.execute(sql_merge)

        res = snowflake_cur.fetchall()

        sql_update = """
        update {DB}.{SCHEMA}.MLS_MEDIA_METADATA t
        set is_active = 0 ,
        UPDATE_TIMESTAMP = CURRENT_TIMESTAMP()
        from (select distinct a.listingid ,a.Media_URL
        from {DB}.{SCHEMA}.mls_media_metadata a
        inner join {DB}.{SCHEMA}.TMP_RETS_MLS_MEDIA_DAILY b
        on a.listingid = b.listingid
        left join  {DB}.{SCHEMA}.TMP_RETS_MLS_MEDIA_DAILY c
        on a.listingid = c.listingid and a.media_url = c.MediaURL
        where c.MediaURL is null  ) s
        where t.listingid = s.listingid
            and t.Media_URL = s.Media_URL
            and is_active = 1
        """.format(SCHEMA=params['schema'], DB=params['database'])

        snowflake_cur.execute(sql_update)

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


start >> mls_media_metadata_daily_glue_task
mls_media_metadata_daily_glue_task >> load_data_RAW_RETS_MEDIA_METADATA
load_data_RAW_RETS_MEDIA_METADATA >> load_data_MLS_MEDIA_METADATA >> end
