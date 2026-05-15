
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
import logging
from datetime import timedelta
from custom.common.email_alert import email_alert
from airflow.models import Variable
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor


default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'datadog-slo-dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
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
    env_var['schema'] = 'DATADOG'
    env_var['role'] = f"svc_{env_value}_etl_role"

    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
        env_var['database_rz'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
        env_var['database_rz'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_TZ'
        env_var['database_rz'] = 'DEV_RZ'
    return env_var


def get_snowflake_params():
    sf_secret = get_snowflake_info()
    params = {'snowflake_user': sf_secret['snf_user'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role'],
              'env': sf_secret['env']
              }

    cursor = SnowflakeCursor(params)
    return cursor, params


def load_datadog_slo_to_snowflake():
    s = snowflake_audit()
    logging.info('Starting copy from S3 to snowflake')
    try:
        logging.info("Start ETL Job")
        cur, params = get_snowflake_params()
        env = params['env']
        schema = params['schema']
        # Start Audit
        s.start_audit(cur, 'datadog_slo', schema,
                      dag.dag_id, 'load_datadog_slo_to_snowflake')
        # truncate the stage tables
        truncate_query = "truncate table DATADOG_SLO;"
        cur.execute(truncate_query)
        # copy the data into table from stage
        copy_query = 'COPY INTO ' + env + '_TZ.DATADOG.DATADOG_SLO FROM  @'\
            + env + '_TZ.DATADOG.DATADOG_STG_DNA/datadog ;'
        cur.execute(copy_query)
        res = cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise err


datadog_glue_job = GlueJobOperator(
    task_id='datadog_glue_job',
    job_name=f"datalake-datadog-slo-extraction-{Variable.get('env')}-invh",
    script_args={
        "--TASK_ID": 'datadog_glue_job',
        "--DAG_ID": dag.dag_id
    },
    dag=dag,
    on_failure_callback=email_alert
)

load_datadog_to_snowflake = PythonOperator(
    task_id='load_datadog_to_snowflake',
    python_callable=load_datadog_slo_to_snowflake,
    dag=dag,
    on_failure_callback=email_alert
)

start_load = DummyOperator(
    task_id='start_load',
    dag=dag,
    on_failure_callback=email_alert
)

dummy_load = DummyOperator(
    task_id='dummy_load',
    dag=dag,
    on_failure_callback=email_alert
)

start_load >> datadog_glue_job >> dummy_load >> load_datadog_to_snowflake
