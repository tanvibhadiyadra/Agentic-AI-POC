from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import logging
from custom.common.email_alert import email_alert
import boto3
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
from custom.common.batch import new_batch
from datetime import timedelta, datetime
import pytz
from custom.common.aws_utility import aws_utility

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 1
}

dag = DAG(
    'roofstock_incremental_ingestion_workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


# get the snowflake authentication information:
def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_value = Variable.get('env')

    # Fetch all Snowflake-related parameters in one API call
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    env_var = {
        'env': env_value,
        'snf_account': ssm_params.get('/users/snowflake/account'),
        'snf_user': ssm_params.get('/users/snowflake/account/user'),
        'snf_key': ssm_params.get('/users/snowflake/account/password')
    }

    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'ROOFSTOCK'
    env_var['database'] = f"{env_value}_RZ"

    return env_var


# Set Snowflake Connection
def set_connection_to_snowflake(sf_secret):
    params = {
        "snowflake_user": sf_secret["snf_user"],
        "password": sf_secret["snf_key"],
        "account": sf_secret["snf_account"],
        "warehouse": sf_secret["warehouse"],
        "database": sf_secret["database"],
        "schema": sf_secret["schema"],
        "snowflake_role": f"svc_{sf_secret['env']}_etl_role"
    }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


def start_batch(**kwargs):
    LATZ = pytz.timezone('America/Los_Angeles')
    datetime_la = datetime.now(LATZ)
    batch = new_batch('RoofStock', datetime_la, datetime_la, 1)
    kwargs['ti'].xcom_push(key='RoofStock', value=batch.get('batch_id'))


def get_column_names(cursor, sf_secret, tablename):
    col_sql = f"""
        SELECT LISTAGG('"' || COLUMN_NAME || '"', ',')
        WITHIN GROUP(ORDER BY ORDINAL_POSITION)
        FROM {sf_secret['env']}_RZ.INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA='{sf_secret['schema']}'
        AND TABLE_NAME= '{tablename}'
        AND COLUMN_NAME NOT IN ('BATCH_ID', 'ETL_INSERTED_TIMESTAMP');"""
    cursor.execute(col_sql)
    column_names = cursor.fetch_single_element()
    column_names = column_names.split(',')
    column_names = ', '.join(str(x) for x in column_names)
    logging.info(f'Column names retrieved from Snowflake: {column_names}')
    return column_names


def get_table_names(cursor, sf_secret):
    # Define the list of tables to exclude within the function
    exclude_tables = ['DATABASECHANGELOG', 'DATABASECHANGELOGLOCK']
    table_sql = "SELECT LISTAGG(DISTINCT TABLE_NAME, ',') " \
        "WITHIN GROUP (ORDER BY TABLE_NAME) " \
        "FROM " + sf_secret['env'] + "_RZ.INFORMATION_SCHEMA.TABLES " \
        "WHERE TABLE_SCHEMA='" + sf_secret['schema'] + "' " \
        "AND TABLE_NAME NOT LIKE '%_LEGACY';"
    cursor.execute(table_sql)
    table_names = cursor.fetch_single_element()
    table_names = table_names.split(',')

    # Exclude the specific tables
    exclude_set = set(exclude_tables)  # Use a set for efficient lookups
    table_names = [table for table in table_names if table not in exclude_set]

    logging.info(f'Table names retrieved from Snowflake: {table_names}')
    return table_names


def copy_views_to_rz(table_name, sf_secret, **kwargs):
    ti = kwargs['ti']  # TaskInstance for logging
    cursor = set_connection_to_snowflake(sf_secret)
    s = snowflake_audit()
    task_instance = kwargs['task_instance']
    roofstock_batch_id = task_instance.xcom_pull(key='RoofStock')
    s.start_audit(cursor, "ROOFSTOCK_INCREMENTAL_RZ_COPY",
                  sf_secret['schema'], dag.dag_id, "copy_to_rz")
    try:
        ti.log.info(f"Starting processing for table: {table_name}")

        # Check record count in source table
        count_sql1 = f"SELECT COUNT(*) FROM ROOFSTOCK_TO_IH_SHARE.INVITATION_HOMES_DATA_EXCHANGE.{table_name};"
        cursor.execute(count_sql1)
        record_count = cursor.fetchall()[0][0]
        if record_count == 0:
            ti.log.info(f"Source view {table_name} is empty. Skipping dataload for {table_name}")
            return

        # Get column names and perform the truncate/insert operation
        column_names = get_column_names(cursor, sf_secret, table_name)
        insert_sql1 = f"""
        INSERT INTO {sf_secret['env']}_RZ.{sf_secret['schema']}.{table_name}
        SELECT {column_names}, '{roofstock_batch_id}' AS BATCH_ID, current_timestamp AS ETL_INSERTED_TIMESTAMP
        FROM ROOFSTOCK_TO_IH_SHARE.INVITATION_HOMES_DATA_EXCHANGE.{table_name}
        WHERE DATE(REFRESHED_AT) <= CURRENT_DATE;
        """
        cursor.execute(insert_sql1)

        ti.log.info(f"Inserted data into {table_name}.")
        res = cursor.fetchall()
        s.end_success_audit(res)
    except Exception as err:
        ti.log.error(f"Error processing table {table_name}: {err}")
        s.end_failure_audit(err)
        raise err
    finally:
        cursor.close()


# Define DAG tasks
start_load = DummyOperator(task_id='start_load', dag=dag)
end_load = DummyOperator(task_id='end_load', dag=dag)

start_roofstock_batch = PythonOperator(
    task_id='start_roofstock_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'response'},
    provide_context=True, dag=dag
)

# TaskGroup to run copy operations in parallel
with TaskGroup('copy_tables', dag=dag) as copy_group:
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    table_names = get_table_names(cursor, sf_secret)

    for table in table_names:
        PythonOperator(
            task_id=f"copy_{table}",
            python_callable=copy_views_to_rz,
            op_kwargs={"table_name": table, "sf_secret": sf_secret},
            dag=dag
        )

# Define task dependencies
start_load >> start_roofstock_batch >> copy_group >> end_load
