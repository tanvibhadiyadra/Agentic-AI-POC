#########################################################################
# This Airflow DAG is used to orchestrate the PLS EXTRACT & LOAD
# DAG is Scheduled daily which triggers a glue job which loads the data
# to S3 which is then loaded to Snowflake RZ zone.
# After loading to RZ, the next step will trigger DBT models which loads
# data to RCZ zone, TZ zone & Updating DIMPRODUCTTYPE1 table.
# Then the final step will extract data from CZ view, creates a file and
# the last Glue job FTPs it to PLS SFTP.
#########################################################################
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
import logging
from datetime import datetime
from datetime import timedelta
import datetime as dt
import pytz
import json
from airflow.models import Variable
from custom.common.email_alert import email_alert
import pendulum
from custom.common.batch import new_batch
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.aws_utility import aws_utility

# Default arguments for DAG
default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 1,
}

# DAG arguments
dag = DAG(
    'pls_workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval="30 05 * * *",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert
)

env = Variable.get("env")


# Function to retrieve Snowflake connection parameters from AWS SSM
def get_sf_connection():
    env = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    if (env == 'prod'):
        warehouse = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        warehouse = 'SVC_ETL_S_WAREHOUSE'
    if (env == 'qa'):
        database = 'QA_RZ'
    elif (env == 'prod'):
        database = 'PROD_RZ'
    else:
        database = 'DEV_RZ'
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    env_var = {
        'env': env,
        'snf_account': ssm_params.get('/users/snowflake/account'),
        'snf_user': ssm_params.get('/users/snowflake/account/user')
    }
    # Return structured Snowflake connection params
    params = {'snowflake_user': env_var['snf_user'],
              'account': env_var['snf_account'],
              'warehouse': warehouse,
              'database': database,
              'schema': 'PLS',
              'snowflake_role': f"svc_{env}_etl_role",
              'env': env_var['env']
              }

    return params


params = get_sf_connection()


# Load S3 raw data to Snowflake RZ zone
def load_pls_data(**kwargs):
    task_instance = kwargs['task_instance']
    s = snowflake_audit()
    fileformat = 'PLS_FILE_FORMAT'
    sf_integration_region = '@' + env + '_RZ.PLS.STG_PLS_DATA'
    snf_schema = 'PLS'
    cur_date = dt.datetime.now(pytz.timezone('America/Chicago')).strftime('%m%d%Y')
    copy_command_columns = Variable.get("pls_copy_command", deserialize_json=True)
    table_list_str = Variable.get("pls_table_list")
    table_list = json.loads(table_list_str)
    for x in table_list:
        table_name = x['tablename']
        current_batch_id = task_instance.xcom_pull(key='PLS Data')
        try:
            cur = SnowflakeCursor(params)
            s.start_audit(cur, 'PLS_DATA', snf_schema,
                          dag.dag_id, 'load_pls_data')
            sql1 = f"""copy into {env}_RZ.{snf_schema}.{table_name} FROM
                    (SELECT {copy_command_columns[table_name]},'{current_batch_id}' AS BATCH_ID,current_timestamp() as "ETL_INSERTED_TIMESTAMP"
                    FROM {sf_integration_region}/{table_name}/pls_{table_name}_{cur_date}.csv)
                file_format = (format_name = {env}_RZ.{snf_schema}.{fileformat});"""
            logging.info(sql1)
            cur.execute(sql1)
            logging.info('Data loaded to Snowflake')
            res = cur.fetchall()
            logging.info(res)
            s.end_success_audit(res)
            cur.close()
        except Exception as err:
            logging.info(err)
            s.end_failure_audit(err)
            raise err


# Retrieve Snowflake Batch values
def start_batch(**kwargs):
    snowflake_cur = SnowflakeCursor(params)
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, 'PLS Data')
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Chicago')
    end_date = datetime.now(LATZ)
    batch = new_batch('PLS Data', start_date, end_date, 1)
    kwargs['ti'].xcom_push(key='PLS Data', value=batch.get('batch_id'))


# DAG tasks
pls_source_extract = GlueJobOperator(
    task_id='pls_source_extract',
    job_name=f"pls-extract-{Variable.get('env')}-invh",
    script_args={
            "--pls_table_list": Variable.get("pls_table_list"),
            "--pls_where_clause": Variable.get("pls_where_clause"),
            "--environment": env},
    dag=dag, on_failure_callback=email_alert
)

run_rcz_dbt_task = DBTOperator(
    task_id='pls_rcz_dbt_job',
    job_name=f"pls-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:pls --vars '{"pls_batch_id": "{{ti.xcom_pull(key="PLS Data")}}"}' '''],
    dag=dag
)

run_tz_dbt_task = DBTOperator(
    task_id='pls_tz_dbt_job',
    job_name=f"pls-images-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tz_pls_property_images --vars '{"pls_batch_id": "'"'"{{ti.xcom_pull(key="PLS Data")}}"'"'"}' '''],
    dag=dag
)

run_tz_dpt1_dbt_task = DBTOperator(
    task_id='pls_tz_dpt1_dbt_job',
    job_name=f"pls-dpt1-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tz_pls_dimproducttype1'''],
    dag=dag
)

load_pls_data_to_snowflake = PythonOperator(
    task_id='load_pls_data_to_snowflake',
    python_callable=load_pls_data,
    dag=dag,
    on_failure_callback=email_alert
)

start_pls_batch = PythonOperator(
    task_id='start_pls_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'pls'},
    provide_context=True, dag=dag
)

outbound_file_glue_job_task = GlueJobOperator(
    task_id='outbound_file_glue_job_task',
    job_name=f'pls-outbound-{env}-invh',
    script_args={
            "--config_file_path": f'datalake-jobs-code-{env}-us-east-1-{Variable.get("account_id")}-invh/dna-datalake-glue/property-shield/pls_config.json'},
    dag=dag, on_failure_callback=email_alert
)

start_load = DummyOperator(
    task_id='start_load',
    dag=dag,
    on_failure_callback=email_alert
)

end_load = DummyOperator(
    task_id='end_load',
    dag=dag,
    on_failure_callback=email_alert
)

start_load >> pls_source_extract >> start_pls_batch >> load_pls_data_to_snowflake >> run_rcz_dbt_task >> run_tz_dbt_task >> run_tz_dpt1_dbt_task >> outbound_file_glue_job_task >> end_load
