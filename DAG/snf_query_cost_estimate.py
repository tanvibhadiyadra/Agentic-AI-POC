from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert
from datetime import timedelta, datetime
import airflow.utils.dates
import boto3
from airflow.models import Variable
from custom.common.snowflake_audit import snowflake_audit

default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 1
}

dag = DAG(
    'snowflake-query-cost-estimate',
    default_args=default_args,
    catchup=False,
    schedule_interval='10 00 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


def get_snowflake_info(ssm_client):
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
    env_var['warehouse'] = 'INVH_ANALYTICS_WAREHOUSE'
    env_var['schema'] = 'account_usage'
    env_var['database'] = 'snowflake'
    return env_var


def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': 'sysadmin'
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


def snf_query_cost_estimate(**kwargs):
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    env = sf_secret['env'].upper()
    cursor = set_connection_to_snowflake(sf_secret)
    task_id = 'snf_query_cost_estimate'
    s = snowflake_audit()
    s.start_audit(cursor, 'snf_query_cost_estimate', 'account_usage',
                  dag.dag_id, task_id)
    mode = Variable.get("snowflake_report_mode")
    if mode == 'INCREMENTAL':
        time_zone_command = """ALTER SESSION SET TIMEZONE = 'UTC';"""
        date_command = f"""
            select max(EXECUTION_START_TIME) from QUALITY.{env}.SNF_QUERY_COST_ESTIMATE
            """
        cursor.execute(time_zone_command)
        cursor.execute(date_command)
        result = cursor.fetchall()
        max_execution_start_time = result[0][0]
        formatted_time = max_execution_start_time.strftime("%Y-%m-%d %H:%M:%S.%fZ")
        option = f"HAVING EXECUTION_START_TIME > '{formatted_time}'"
        table_row_count = "30"
    elif mode == 'HISTORICAL':
        truncate_command = f"""
            truncate table QUALITY.{env}.SNF_QUERY_COST_ESTIMATE
            """
        cursor.execute(truncate_command)
        formatted_time = datetime.now().strftime('%Y-%m-%dT%H:%M:%S.%fZ')
        one_year_ago = (datetime.now() - timedelta(days=365)).strftime('%Y-%m-%dT%H:%M:%S.%fZ')
        option = f"HAVING EXECUTION_START_TIME > '{one_year_ago}'"
        table_row_count = "365"
    time_zone_command = """ALTER SESSION SET TIMEZONE = 'UTC';"""
    snf_command = f"""
        merge INTO QUALITY.{env}.SNF_QUERY_COST_ESTIMATE s
        using (
        WITH
        filtered_queries AS (
            SELECT
                QUERY_ID,
                QUERY_TEXT AS original_query_text,
                REPLACE(REPLACE(query_tag, '\n', ''), ' ', '') AS query_tag,
                DATABASE_NAME,
                SCHEMA_NAME,
                ROLE_NAME,
                USER_NAME,
                WAREHOUSE_ID,
                WAREHOUSE_NAME,
                SESSION_ID,
                dateadd(
                    'millisecond',
                    queued_overload_time + compilation_time +
                    queued_provisioning_time + queued_repair_time +
                    list_external_files_time,
                    start_time
                ) AS execution_start_time,
                end_time
            FROM snowflake.account_usage.query_history AS q
            WHERE TRUE
                AND warehouse_size IS NOT NULL
                AND start_time >= DATEADD('day', -{table_row_count}, DATEADD('day', -1, CURRENT_DATE))
        ),
        -- 1 row per hour from 30 days ago until the end of today
        hours_list AS (
            SELECT
                DATEADD(
                    'hour',
                    '-' || row_number() over (order by null),
                    DATEADD('day', '+1', current_date)
                ) as hour_start,
                DATEADD('hour', '+1', hour_start) AS hour_end
            FROM TABLE(generator(rowcount => (24*{table_row_count}))) t
        ),
        -- 1 row per hour a query ran
        query_hours AS (
            SELECT
                hl.hour_start,
                hl.hour_end,
                queries.*
            FROM hours_list AS hl
            INNER JOIN filtered_queries AS queries
                ON hl.hour_start >= DATE_TRUNC('hour', queries.execution_start_time)
                AND hl.hour_start <= queries.end_time
        ),
        query_seconds_per_hour AS (
            SELECT
                *,
                DATEDIFF('millisecond', GREATEST(execution_start_time, hour_start), LEAST(end_time, hour_end)) AS num_milliseconds_query_ran,
                SUM(num_milliseconds_query_ran) OVER (PARTITION BY warehouse_id, hour_start) AS total_query_milliseconds_in_hour,
                num_milliseconds_query_ran/total_query_milliseconds_in_hour AS fraction_of_total_query_time_in_hour,
                hour_start AS hour
            FROM query_hours
        ),
        credits_billed_per_hour AS (
            SELECT
                start_time AS hour,
                warehouse_id,
                credits_used
            FROM snowflake.account_usage.warehouse_metering_history
        ),
        query_cost AS (
            SELECT
                query.*,
                credits.credits_used*fraction_of_total_query_time_in_hour as credits_consumed,
                CASE WHEN DATE(query.execution_start_time) <= '2025-01-16'
                     THEN credits.credits_used*2.64
                     WHEN DATE(query.execution_start_time) > '2025-01-16'
                     THEN credits.credits_used*2.52
                END as actual_warehouse_cost,
                CASE WHEN DATE(query.execution_start_time) <= '2025-01-16'
                     THEN credits.credits_used*fraction_of_total_query_time_in_hour*2.64
                     WHEN DATE(query.execution_start_time) > '2025-01-16'
                     THEN credits.credits_used*fraction_of_total_query_time_in_hour*2.52
                END as query_allocated_cost_in_hour
            FROM query_seconds_per_hour AS query
            INNER JOIN credits_billed_per_hour AS credits
                ON query.warehouse_id=credits.warehouse_id
                AND query.hour=credits.hour
        )
            SELECT DISTINCT
                QUERY_ID,
                QUERY_TAG,
                EXECUTION_START_TIME,
                END_TIME,
                USER_NAME,
                DATABASE_NAME,
                SCHEMA_NAME,
                ROLE_NAME,
                a.HOME_DEPARTMENT AS TEAM,
                WAREHOUSE_ID,
                WAREHOUSE_NAME,
                CREDITS_CONSUMED,
                SESSION_ID,
                SUM(query_allocated_cost_in_hour) AS QUERY_COST,
                ANY_VALUE(original_query_text) AS QUERY_TEXT,
                SUM(num_milliseconds_query_ran) / 1000 AS QUERY_EXECUTION_TIME
            FROM query_cost b
                left join {env}_CZ.HUMAN_RESOURCE_ANALYSIS.WORKDAY_CENSUS A on  UPPER(CONCAT(LEGAL_FIRST_NAME,'_', LEGAL_LAST_NAME)) = b.user_name
                group by 1,2,3,4,5,6,7,8,9,10,11,12,13  {option}
                QUALIFY(row_number() OVER (partition by QUERY_ID,QUERY_TAG,EXECUTION_START_TIME,END_TIME,USER_NAME,TEAM,WAREHOUSE_ID,WAREHOUSE_NAME,CREDITS_CONSUMED,QUERY_COST,QUERY_TEXT,QUERY_EXECUTION_TIME,DATABASE_NAME,SCHEMA_NAME,ROLE_NAME ORDER BY QUERY_ID)) =1) as t
            on s.query_id = t.query_id and s.query_cost = t.query_cost
            when matched then update set s.query_cost = t.query_cost
            WHEN NOT MATCHED THEN INSERT (QUERY_ID,
                QUERY_TAG,EXECUTION_START_TIME,END_TIME,USER_NAME,TEAM,WAREHOUSE_ID,WAREHOUSE_NAME,CREDITS_CONSUMED,SESSION_ID,QUERY_COST,QUERY_TEXT,QUERY_EXECUTION_TIME,DATABASE_NAME,SCHEMA_NAME,ROLE_NAME)
            VALUES(T.QUERY_ID,
                T.QUERY_TAG,T.EXECUTION_START_TIME,T.END_TIME,T.USER_NAME,T.TEAM,T.WAREHOUSE_ID,T.WAREHOUSE_NAME,T.CREDITS_CONSUMED,T.SESSION_ID,T.QUERY_COST,T.QUERY_TEXT,T.QUERY_EXECUTION_TIME,T.DATABASE_NAME,T.SCHEMA_NAME,T.ROLE_NAME)
    """
    cursor.execute(time_zone_command)
    cursor.execute(snf_command)
    cursor.close()


snf_task = PythonOperator(
    task_id='snf_query_cost_estimate',
    python_callable=snf_query_cost_estimate, dag=dag,
    provide_context=True
)


start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)

start >> snf_task >> end
