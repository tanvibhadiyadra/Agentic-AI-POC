import logging
import time
from datetime import datetime, date
import json
import boto3
import pandas as pd
import pytz
import traceback
import pendulum
from airflow import DAG
from airflow import AirflowException
from custom.common.batch import new_batch
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
from custom.common.email_alert import email_alert
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.utils.trigger_rule import TriggerRule
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator


BATCH_SIZE = 5  # Use your batch size


# custom error callback function to log errors in S3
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
            f"servicenow/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


def get_snowflake_info():
    """Fetches Snowflake connection parameters from AWS SSM."""
    logging.info('Getting env info')

    try:
        logging.info('Getting env info')

        session = boto3.session.Session()
        ssm_client = session.client('ssm', region_name='us-east-1')

        env_value = Variable.get('env')

        snf_acc_param = ssm_client.get_parameter(
            Name='/users/snowflake/account', WithDecryption=True)
        snf_acc_value = snf_acc_param.get('Parameter').get('Value')

        snf_user_param = ssm_client.get_parameter(
            Name='/users/snowflake/account/user', WithDecryption=True)
        snf_user_value = snf_user_param.get('Parameter').get('Value')

        snf_key_param = ssm_client.get_parameter(
            Name='/users/snowflake/account/password', WithDecryption=True)
        snf_key_value = snf_key_param.get('Parameter').get('Value')
        env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user': snf_user_value, 'snf_key': snf_key_value}
        env_var['schema'] = 'SERVICENOW'
        env_var['role'] = f"svc_{env_value}_etl_role"
        if (env_value == 'prod'):
            env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
        else:
            env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'

        if (env_value == 'qa'):
            env_var['database'] = 'QA_RZ'
        elif (env_value == 'prod'):
            env_var['database'] = 'PROD_RZ'
        else:
            env_var['database'] = 'DEV_RZ'

        stage_location = f"@{env_value.upper()}_RZ.SERVICENOW.SERVICENOW_STAGE"
        file_format_name = f"{env_value.upper()}_RZ.SERVICENOW.SERVICENOW_JSON"

        params = {
            'snowflake_user': env_var['snf_user'],
            'password': env_var['snf_key'],
            'account': env_var['snf_account'],
            'warehouse': env_var['warehouse'],
            'database': env_var['database'],
            'schema': env_var['schema'],
            'snowflake_role': env_var['role'],
            'stage_location': stage_location,
            'file_format_name': file_format_name
        }
        return params, env_value
    except Exception as e:
        logging.error(f"Error fetching AWS SSM parameters during DAG parsing. Returning default connection info. Error: {e}")
        raise AirflowException(f"Fetch Snowflake connection parameters from AWS SSM failed: {e}")


# Start the rad batch and get batch_id
def start_batch(**kwargs):
    try:
        """ This function help to fetch the batchid"""
        SNOWFLAKE_PARAMS = get_snowflake_info()
        params = SNOWFLAKE_PARAMS[0]
        env = SNOWFLAKE_PARAMS[1]
        snowflake_cur = SnowflakeCursor(params)
        get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, 'SERVICENOW')
        snowflake_cur.execute(get_batch_sql)
        batch_info = snowflake_cur.fetchall()
        if not batch_info:
            start_date = "1990-01-01 00:00:00.000"
        else:
            start_date = batch_info[0][3]
        logging.info(start_date)
        LATZ = pytz.timezone('America/Los_Angeles')
        end_date = datetime.now(LATZ)
        batch = new_batch('SERVICENOW', start_date, end_date, 1)
        logging.info(f"Batch ID: {batch.get('batch_id')}")
        kwargs['ti'].xcom_push(key='SERVICENOW_BATCHID', value=batch.get('batch_id'))
    except Exception as e:
        logging.error(f"Fail to generate Batch_id. Error: {e}")
        raise AirflowException(f"Process failed during generation of Batch_id: {e}")


# ------------------------------
# Task 1 Ã¢â€ â€™ Read tables from Snowflake & update Variable
# ------------------------------
def read_snowflake_task_fn():
    try:
        query = Variable.get("servicenow_sys_updated_read_query")
        SNOWFLAKE_PARAMS = get_snowflake_info()
        params = SNOWFLAKE_PARAMS[0]
        # env = SNOWFLAKE_PARAMS[1]

        cur = SnowflakeCursor(params)
        # The query returns 'table_name' and 'sys_updated_on'
        cur.execute(query)
        rows = cur.fetchall()

        # This converts column names to lowercase, resulting in keys like 'table_name'
        col_names = [desc[0].lower() for desc in cur.cur.description]
        df = pd.DataFrame(rows, columns=col_names)
        # Convert datetime columns to string to avoid JSON errors
        df['sys_updated_on'] = pd.to_datetime(
            df['sys_updated_on'], errors='coerce'
        ).dt.strftime('%Y-%m-%d %H:%M:%S')
        tables_list = df.to_dict(orient='records')
        # SAFE VARIABLE STORE
        Variable.set("servicenow_tables_list_lmt", json.dumps(tables_list))
        logging.info(f"Successfully fetched {len(tables_list)} tables and stored in Variable")
        cur.close()
    except Exception as e:
        logging.error(f"FATAL ERROR during DAG parsing: Could not connect to Snowflake to fetch table list. {e}")
        cur.close()
        raise AirflowException(f"Initial Snowflake read failed: {e}")


def snowflake_task_fn(tablename, **kwargs):
    """
    COPY JSON from S3 to Snowflake table.
    Each JSON element becomes a separate row.
    Adds batch_id, sys_updated_on from JSON, raw JSON, inserted_date.
    """
    s = snowflake_audit()
    logging.info(f"[{time.strftime('%X')}] Snowflake task started: {tablename}")
    ti = kwargs['ti']
    batch_id = ti.xcom_pull(key='SERVICENOW_BATCHID')

    params, env = get_snowflake_info()
    cur = SnowflakeCursor(params)
    s.start_audit(cur, tablename, params['schema'], dag.dag_id, batch_id)

    stage_location = params['stage_location']
    file_format_name = params['file_format_name']
    # for partition folder
    run_date = date.today().strftime("%Y-%m-%d")
    partition_folder = f"run_date={run_date}"

    try:
        # Assume stage or S3 external table already created
        # s3_stage_path = f"@SERVICENOW_STAGE/{tablename}/"
        sql = f"""COPY INTO {params['database']}.{params['schema']}.{tablename}
                FROM (
                    SELECT
                        $1,                                     -- The full JSON object
                        $1:sys_updated_on::TIMESTAMP_NTZ,       -- Extract element and cast to Timestamp
                        CURRENT_TIMESTAMP() AS etl_inserted_timestamp,
                        '{batch_id}' AS batch_id
                    FROM {stage_location}/{tablename}/{partition_folder}/ t
                )
                FILE_FORMAT = (FORMAT_NAME = {file_format_name});"""

        logging.info(f"Executing Snowflake COPY INTO for table {tablename}")
        cur.execute(sql)
        logging.info(f"Successfully loaded data for table {tablename}")
        cur.close()
    except Exception as e:
        logging.error(f"Error in Snowflake COPY INTO for {tablename}: {e}")
        cur.rollback()
        cur.close()
        # MUST raise to turn the task RED
        raise AirflowException(f"Snowflake copy command Failed: {e}")


default_args = {
    'provide_context': True,
    'retries': 2
}

# --- DAG DEFINITION ---
with DAG(
    dag_id='servicenow_workflow',
    start_date=pendulum.datetime(2026, 1, 7, tz="America/Chicago"),
    catchup=False,
    default_args=default_args,
    # 12:30 AM CST (Winter) / 1:30 AM CDT (Summer)
    schedule='0 6 * * *',
    on_failure_callback=email_alert,
    tags=['servicenow', 'snowflake', 'batch']
) as dag:

    # Task 1: Read tables from Snowflake and update Variable
    read_tables = PythonOperator(
        task_id='read_snowflake_tables',
        python_callable=read_snowflake_task_fn,
        on_failure_callback=handle_error,
        dag=dag
    )

    set_batch_id_task = PythonOperator(
        task_id='servicenow_batch_id',
        python_callable=start_batch,
        provide_context=True,
        on_failure_callback=handle_error,
        dag=dag
    )

    run_dbt_task = DBTOperator(
        task_id='servicenow_rcz_dbt_job',
        job_name=f"servicenow-job-{Variable.get('env')}-invh",
        timeout=5400,
        check_interval=120,
        steps_override=[
            '''dbt run --select tag:servicenow --vars '{"servicenow_batch_id": "{{ ti.xcom_pull(key="SERVICENOW_BATCHID")}}"}' '''
        ],
        on_failure_callback=handle_error,
        dag=dag
    )

    # Start and End tasks
    start_load = DummyOperator(task_id='start_load')
    end_load = DummyOperator(task_id='end_load')
    snowflake_start_load = DummyOperator(task_id='snowflake_start_load')
    snowflake_end_load = DummyOperator(task_id='snowflake_end_load')
    # Ensure read happens first
    start_load >> set_batch_id_task >> read_tables >> snowflake_start_load
    # ------------------------------------------------
    # SAFE READ AT DAG PARSE TIME
    # ------------------------------------------------
    try:
        # Always deserialize JSON when reading the Variable
        file_list_raw = Variable.get(
            "servicenow_tables_list_lmt",
            default_var="[]"
        )
        file_list = json.loads(file_list_raw)  # <-- ensures this is a list of dicts
    except Exception as e:
        logging.warning(f"Could not read servicenow_tables_list Variable, defaulting to empty list. Error: {e}")
        raise e

    previous_batch = snowflake_start_load

    if not file_list:
        # If no tables, connect start -> end
        snowflake_start_load >> snowflake_end_load
        logging.warning("No tables fetched from Snowflake. DAG will run empty.")
    else:
        # Create batches
        batches = [file_list[i:i + BATCH_SIZE] for i in range(0, len(file_list), BATCH_SIZE)]
        for batch_index, batch in enumerate(batches):
            with TaskGroup(group_id=f'batch_{batch_index + 1}') as batch_group:
                for x in batch:
                    table_name = x['table_name']
                    last_updated_time = x['sys_updated_on']

                    glue_task = GlueJobOperator(
                        task_id=f'glue_task_{table_name}',
                        job_name=(
                            "servicenow-data-ingetion-" + Variable.get('env') + "-invh"
                        ),
                        script_args={
                            "--TASK_ID": f'glue_task_{table_name}',
                            "--DAG_ID": dag.dag_id,
                            "--table_name": table_name,
                            "--sys_updated_on_filter": last_updated_time
                        },
                        trigger_rule=TriggerRule.ALL_SUCCESS,
                        on_failure_callback=handle_error,
                        dag=dag
                    )

                    snowflake_task = PythonOperator(
                        task_id=f"snowflake_{table_name}",
                        python_callable=snowflake_task_fn,
                        op_kwargs={"tablename": table_name},
                        on_failure_callback=handle_error,
                        dag=dag
                    )

                    # Glue must finish before Snowflake for same table
                    glue_task >> snowflake_task

            # Sequential batches
            previous_batch >> batch_group
            previous_batch = batch_group

        # Connect last batch to end
        previous_batch >> snowflake_end_load >> run_dbt_task >> end_load
