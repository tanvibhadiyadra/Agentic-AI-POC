from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
from airflow.models import Variable
from custom.common.email_alert import email_alert
import boto3
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from airflow.operators.python_operator import PythonOperator

default_args = {
    'owner': 'data-and-analytics',
    'start_date': '01-01-2025',
    'provide_context': True,
    'retries': 1,
    'max_active_runs': 1,
}

# Dag will run on 5th minute of every hour.
dag = DAG(
    'salesforce_schema_drift',
    default_args=default_args,
    schedule_interval='50 * * * *',
    catchup=False,
    on_failure_callback=email_alert,
)


# Get Snowflake Credentials.
def get_snowflake_info():
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')

    env_value = Variable.get("env")

    snf_acc_param = ssm_client.get_parameter(
        Name="/users/snowflake/account", WithDecryption=True
    )
    snf_acc_value = snf_acc_param.get("Parameter").get("Value")

    snf_user_param = ssm_client.get_parameter(
        Name="/users/snowflake/account/user", WithDecryption=True
    )
    snf_user_value = snf_user_param.get("Parameter").get("Value")

    snf_key_param = ssm_client.get_parameter(
        Name="/users/snowflake/account/password", WithDecryption=True
    )
    snf_key_value = snf_key_param.get("Parameter").get("Value")
    env_var = {
        "env": env_value,
        "snf_account": snf_acc_value,
        "snf_user": snf_user_value,
        "snf_key": snf_key_value,
    }

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    env_var["schema"] = "SCHEMA_SNAPSHOTS"
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'

    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"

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
        "snowflake_role": sf_secret["role"],
    }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


# Load the details of any schema drift on salesforce tables into alert table
def load_schema_drift_to_alert_table():
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    snf_db = sf_secret["database"]
    snf_schema = sf_secret["schema"]
    env = sf_secret["env"]
    task_id = "load_schema_drift_to_alert_table"
    try:
        s = snowflake_audit()
        s.start_audit(cursor, "SCHEMA_DRIFT",
                      snf_schema, dag.dag_id, task_id)
        sql_query = f"""
            INSERT INTO QUALITY.{env}.ALERT_TABLE (batch_id, insert_timestamp, table_name, summary, alert_type, action_on)
                (SELECT
                    DBT_SCD_ID,
                    CURRENT_TIMESTAMP,
                    TABLE_NAME,
                    OBJECT_CONSTRUCT_KEEP_NULL('SCHEMA_DRIFT_TABLE_NAME', CONCAT(TABLE_CATALOG, '.', TABLE_SCHEMA, '.', TABLE_NAME), 'SCHEMA_DRIFT_COLUMN_NAME',
                                COLUMN_NAME, 'SCHEMA_DRIFT_COLUMN_DATA_TYPE', DATA_TYPE, 'DBT_VALID_FROM', CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', DBT_VALID_FROM),
                                'DBT_VALID_TO', CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', DBT_VALID_TO)),
                    'SCHEMA_DRIFT',
                    'COLUMN'
                FROM {snf_db}.{snf_schema}.SALESFORCE_SCHEMA_SNAPSHOT
                    WHERE TRUNC(COALESCE(CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', DBT_VALID_TO),CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', DBT_VALID_FROM)), 'HOUR') >= TRUNC(CURRENT_TIMESTAMP, 'HOUR'))
                """
        cursor.execute(sql_query)
        res = cursor.fetchall()
        s.end_success_audit(res)
        cursor.close()
    except Exception as e:
        s.end_failure_audit(e)
        raise (e)


load_schema_drift_to_alert_table = PythonOperator(
    task_id="load_schema_drift_to_alert_table",
    python_callable=load_schema_drift_to_alert_table,
    dag=dag,
    provide_context=True,
)

dbt_task = DBTOperator(
    task_id='dbt_trigger_job',
    job_name=f"salesforce-snapshots-{Variable.get('env')}-invh",
    dag=dag, timeout=5400, check_interval=30)

dbt_task >> load_schema_drift_to_alert_table
