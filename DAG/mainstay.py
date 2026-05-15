# Import Airflow core modules
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from custom.operator.dbt.DBTOperator import DBTOperator
import logging
from datetime import timedelta
import boto3
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
from ast import literal_eval
from airflow.utils.trigger_rule import TriggerRule
import json

load_config = json.loads(Variable.get("mainstay_load_config"))

# DAG default arguments
default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 1
}


# Define the DAG itself
dag = DAG(
    'ox_mainstay_workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


# Retrieve Snowflake secrets and env info from AWS SSM and Airflow Variables
def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_value = Variable.get('env')

    # Get secure Snowflake credentials from AWS SSM Parameter Store
    snf_acc_value = ssm_client.get_parameter(Name='/users/snowflake/account', WithDecryption=True)['Parameter']['Value']
    snf_user_value = ssm_client.get_parameter(Name='/users/snowflake/account/user', WithDecryption=True)['Parameter']['Value']
    snf_key_value = ssm_client.get_parameter(Name='/users/snowflake/account/password', WithDecryption=True)['Parameter']['Value']

    # Build dictionary of Snowflake connection info
    env_var = {
        'env': env_value,
        'snf_account': snf_acc_value,
        'snf_user': snf_user_value,
        'snf_key': snf_key_value,
        'warehouse': 'SVC_PROD_ETL_S_WAREHOUSE' if env_value == 'prod' else 'SVC_ETL_S_WAREHOUSE',
        'schema': 'MAINSTAY',
        'database': f"{env_value}_RZ"
    }
    return env_var


# Open a Snowflake connection using custom helper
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
    return SnowflakeCursor(params)


# Get list of column names for a table
def get_column_names(cursor, sf_secret, tablename):
    col_sql = (
        "SELECT LISTAGG(COLUMN_NAME,',') "
        "WITHIN GROUP(ORDER BY ORDINAL_POSITION) "
        f"FROM {sf_secret['env']}_RZ.INFORMATION_SCHEMA.COLUMNS "
        f"WHERE TABLE_SCHEMA='{sf_secret['schema']}' AND TABLE_NAME='{tablename}';"
    )
    cursor.execute(col_sql)
    column_names = cursor.fetch_single_element()
    column_names = column_names.split(',')
    column_names = ', '.join(str(x) for x in column_names)
    logging.info(f'Column names retrieved from Snowflake: {column_names}')
    return column_names


# Main function to load each table
def copy_table_to_rz(table_name, sf_secret, source_database, source_schema, **kwargs):
    ti = kwargs['ti']
    cursor = set_connection_to_snowflake(sf_secret)

    # Load Admin variable config
    table_config = load_config.get(table_name.upper(), {"mode": "TRUNCATE"})
    mode = table_config["mode"].upper()
    key_columns = table_config.get("key_columns", [])
    cdc_filters = table_config.get("cdc_filters", [])  # list of {column, condition}

    # Start custom audit logging
    s = snowflake_audit()
    s.start_audit(cursor, "MAINSTAY_RZ_COPY", sf_secret['schema'], dag.dag_id, f"copy_to_rz_{mode}")

    try:
        ti.log.info(f"Starting {mode} load for table: {table_name}")

        # Step 1: Check if source has rows
        check_sql = f"SELECT 1 FROM {source_database}.{source_schema}.{table_name} LIMIT 1;"
        cursor.execute(check_sql)
        if not cursor.fetchone():
            ti.log.info(f"Source view {table_name} is empty. Skipping dataload.")
            return

        # Step 2: Get column list
        column_names = get_column_names(cursor, sf_secret, table_name)
        target_table = f"{sf_secret['env']}_RZ.{sf_secret['schema']}.{table_name}"
        source_table = f"{source_database}.{source_schema}.{table_name}"

        # Step 3: Load Modes
        if mode == "TRUNCATE":
            truncate_sql = f"TRUNCATE TABLE {target_table};"
            cursor.execute(truncate_sql)
            ti.log.info(f"Truncated target table {table_name}.")

            insert_sql = f"INSERT INTO {target_table} SELECT {column_names} FROM {source_table};"
            cursor.execute(insert_sql)
            res = cursor.fetchall()
            s.end_success_audit(res)

        elif mode == "APPEND":
            if not cdc_filters:
                raise ValueError(f"CDC filters required for APPEND mode: {table_name}")

            # Build WHERE clause
            filter_conditions = " OR ".join([f"{f['column']} {f['condition']}" for f in cdc_filters])
            insert_sql = (
                f"INSERT INTO {target_table} "
                f"SELECT {column_names} FROM {source_table} "
                f"WHERE {filter_conditions};"
            )
            print(insert_sql)
            cursor.execute(insert_sql)
            res = cursor.fetchall()
            s.end_success_audit(res)

        elif mode == "MERGE":
            if not key_columns:
                raise ValueError(f"Key columns required for MERGE mode: {table_name}")
            if not cdc_filters:
                raise ValueError(f"CDC filters required for MERGE mode: {table_name}")

            merge_condition = " AND ".join([f"T.{col}=S.{col}" for col in key_columns])
            filter_conditions = " OR ".join([f"{f['column']} >= (SELECT MAX({f['column']}) FROM {target_table})" for f in cdc_filters])
            merge_sql = f"""
                MERGE INTO {target_table} T
                USING (SELECT {column_names} FROM {source_table} WHERE {filter_conditions}) S
                ON {merge_condition}
                WHEN MATCHED THEN UPDATE SET {", ".join([f"{col}=S.{col}" for col in column_names.split(",")])}
                WHEN NOT MATCHED THEN INSERT ({column_names}) VALUES ({column_names});
            """
            print(merge_sql)
            cursor.execute(merge_sql)
            res = cursor.fetchall()
            s.end_success_audit(res)

        else:
            raise ValueError(f"Unsupported load mode {mode} for table {table_name}")

        # Step 4: Audit Success
        s.end_success_audit(res)

    except Exception as err:
        ti.log.error(f"Error processing table {table_name}: {err}")
        s.end_failure_audit(err)
        raise
    finally:
        cursor.close()


# Dummy start and end tasks for flow control
start_load = DummyOperator(task_id='start_load', dag=dag)
end_load = DummyOperator(task_id='end_load', dag=dag)

# TaskGroup to hold one PythonOperator per table
with TaskGroup('copy_tables', dag=dag) as copy_group:
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    table_names = list(load_config.keys())
    source_config = Variable.get("mainstay_source_config", deserialize_json=True)

    for table in table_names:
        # Choose source based on table name
        if 'buildzoom' in table.lower():
            source_database = source_config["buildzoom"]["database"]
            source_schema = source_config["buildzoom"]["schema"]
        else:
            source_database = source_config["default"]["database"]
            source_schema = source_config["default"]["schema"]

        # Create PythonOperator for this table
        PythonOperator(
            task_id=f"copy_{table.lower()}",
            python_callable=copy_table_to_rz,
            op_kwargs={
                "table_name": table,
                "sf_secret": sf_secret,
                "source_database": source_database,
                "source_schema": source_schema
            },
            dag=dag
        )

# Define task dependencies
start_load >> copy_group >> end_load


# DQF section (conditional)
def invoke_flow(args, step_number):
    return DBTOperator(
        task_id=f"dqf_check_{args}_{step_number}",
        job_name=f'mainstay-quality-checks-{Variable.get("env")}-invh-v{step_number}',
        timeout=7200,
        check_interval=30,
        steps_override=[
            f'''dbt run --select non_standardized_dqf.py --vars '{{"non_standardized_dqf_config_name": "{args}.json" }}' '''
        ],
        trigger_rule=TriggerRule.ALL_SUCCESS,
        dag=dag
    )


# Admin toggle: enable/disable DQF
enable_dqf = Variable.get("enable_mainstay_dqf", default_var="false").lower() == "true"

if enable_dqf:
    # Final dummy task only when DQF is enabled
    dqf_checks_done = DummyOperator(
        task_id="dqf_checks_done",
        dag=dag
    )
    variable_value = Variable.get("mainstay_non_standard_table_names_all", default_var={}, deserialize_json=True)

    # Ensure variable_value is a Python object
    if isinstance(variable_value, str):
        variable_value = literal_eval(variable_value)

    for step_number, (set_name, tables) in enumerate(variable_value.items(), start=1):
        for table_name in tables:
            current_task = invoke_flow(table_name, step_number)
            end_load >> current_task >> dqf_checks_done
# else: do nothing — DAG ends at end_load
