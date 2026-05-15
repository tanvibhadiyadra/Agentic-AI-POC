#####################################
# DAG for loading All MLS curated
# data in snowflake TZ database
#####################################

from datetime import timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
import airflow.utils.dates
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
    dag_id='mls-media-download-daily',
    default_args=default_args,
    schedule_interval='30 9 * * *',  # calling daily at 7:30 AM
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


def load_MLS_MEDIA_METADATA():
    s = snowflake_audit()
    try:
        task_id = 'load_MLS_MEDIA_METADATA'
        params = get_snowflake_info()
        snowflake_cur = SnowflakeCursor(params)
        env_cap_value = params['database'].split('_')[0]
        s.start_audit(snowflake_cur, 'MLS_MEDIA_METADATA',
                      params['schema'], dag.dag_id, task_id)
        sql_temp = """
            create or replace temp table {DB}.{SCHEMA}.TMP_MLS_MEDIA_DAILY
            as (select DISTINCT A.ListingId,
                A.ListingDate,
                A.MediaURL,
                A.Description,
                A.MediaRank,
                S.MARKETPLACE,
                S.FEED,
                max(S.FULLADDRESS) as FULLADDRESS,
                max(a.ModificationTimestamp) as ModificationTimestamp
            from (
            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                 as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_CHARLOTTE_TRIAD_RENT,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_CHARLOTTE_TRIAD_SALES,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            --CHARLOTTE_TRIANGLE
            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_CHARLOTTE_TRIANGLE_RENT,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_CHARLOTTE_TRIANGLE_SALES,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all
            -- ATLANTA
            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_ATLANTA_SALES,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_ATLANTA_RENT,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            -- Florida
            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :LongDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :ModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_FLORIDA_SALES,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :LongDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :ModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_FLORIDA_RENT,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            -- MIAMI
            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_MIAMI_SALES_MLS,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_MIAMI_RENT_MLS,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            -- PHOENIX
            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_PHOENIX_SALES_MLS,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :BridgeModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_PHOENIX_RENT_MLS,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            --SEATTLE
            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :ModificationTimestamp::Timestamp)
                as ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_SEATTLE_RENT,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5

            union all

            select JSON_DATA :ListingId::varchar as ListingId,
                JSON_DATA :ListingContractDate::Date as ListingDate,
                value :MediaURL::varchar as MediaURL,
                value :ShortDescription::varchar as Description,
                value :Order::integer as MediaRank,
                max(JSON_DATA :ModificationTimestamp::Timestamp) as
                ModificationTimestamp
            from  {env_cap_value}_RZ.{SCHEMA}.RAW_SEATTLE_SALES,
                lateral flatten (input => JSON_DATA :Media)
            WHERE TO_DATE(timestamp) >= current_date() - 1
            group by 1,2,3,4,5
        ) A
        INNER JOIN {DB}.{SCHEMA}.CURATED_MASTER_MLS_STANDARDIZE_DATA S
        on s.listingid = A.listingid
        group by 1,2,3,4,5,6,7)
        """.format(env_cap_value=env_cap_value, SCHEMA=params['schema'],
                   DB=params['database'])

        snowflake_cur.execute(sql_temp)

        sql_merge = """
        MERGE INTO {DB}.{SCHEMA}.MLS_MEDIA_METADATA AS trg
        USING (select * from {DB}.{SCHEMA}.TMP_MLS_MEDIA_DAILY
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
        inner join {DB}.{SCHEMA}.TMP_MLS_MEDIA_DAILY b
        on a.listingid = b.listingid
        left join  {DB}.{SCHEMA}.TMP_MLS_MEDIA_DAILY c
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


start >> load_data_MLS_MEDIA_METADATA >> end
