from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
import logging
from custom.common.snowflake_utility import SnowflakeCursor
from datetime import datetime as dt
from datetime import timedelta
import pytz
from airflow.models import Variable
from custom.common.email_alert import email_alert
import pendulum
from custom.common.batch import new_batch
import ast
from custom.common.aws_utility import aws_utility
from airflow.utils.trigger_rule import TriggerRule

# Default DAG arguments
default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 1,
}

# Defining the DAG
dag = DAG(
    'oxford_economics_workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval="30 4 1 * *",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=900),
    on_failure_callback=email_alert
)


# Function to retrieve Snowflake connection parameters from AWS SSM
def get_sf_connection():
    env = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    if (env == 'prod'):
        warehouse = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        warehouse = 'SVC_ETL_S_WAREHOUSE'
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    env_var = {
        'env': env,
        'snf_account': ssm_params.get('/users/snowflake/account'),
        'snf_user': ssm_params.get('/users/snowflake/account/user')
    }
    params = {'snowflake_user': env_var['snf_user'],
              'account': env_var['snf_account'],
              'warehouse': warehouse,
              'database': f'{env}_RZ',
              'schema': 'OXFORD_ECON',
              'snowflake_role': f"svc_{env}_etl_role",
              'env': env_var['env']
              }

    return params


def get_year_range_var(extract_year_range):

    start_year_raw, end_year_raw = extract_year_range
    # Attempt integer conversion
    try:
        start_year = int(start_year_raw)
        end_year = int(end_year_raw)
    except Exception:
        logging.error(
            f"Invalid year format in ox_year_range → start={start_year_raw}, end={end_year_raw}"
        )
        return None

    # Validate range
    if start_year > end_year:
        logging.error(
            f"Invalid year range: start_year ({start_year}) > end_year ({end_year})"
        )
        return None

    logging.info(f"YEAR RANGE OVERRIDE ENABLED → {start_year} to {end_year}")

    return start_year, end_year


# Create Glue job tasks dynamically based on table list
table_list = ast.literal_eval(Variable.get("oxford_economics_table_list"))
# Set default values these will be overridden if a valid year range is provided
extraction_start_year = dt.now().year
extraction_end_year = dt.now().year
extract_year_range = ast.literal_eval(Variable.get("oxford_economics_extract_year_range"))

if isinstance(extract_year_range, list) and len(extract_year_range) == 2:
    validated_range = get_year_range_var(extract_year_range)
    if validated_range is None:
        # Fail immediately instead of falling back to defaults
        raise ValueError(
            f"Invalid year range provided in Airflow Variable oxford_economics_extract_year_range → {extract_year_range}"
        )
    extraction_start_year, extraction_end_year = validated_range
else:
    raise ValueError("Expected a list of two years in Airflow Variable.")
glue_trigger = []
for i, x in enumerate(table_list):
    a = GlueJobOperator(
        task_id='oxford_economics_ingestion_'+str(x),
        job_name="oxford-economics-ingestion-"+Variable.get("env")+"-invh",
        script_args={
            "--table_name": x,
            "--TASK_ID": 'oxford_economics_ingestion_'+str(x),
            "--DAG_ID": dag.dag_id,
            "--extraction_start_year": str(extraction_start_year),
            "--extraction_end_year": str(extraction_end_year)
        },
        dag=dag,
        on_failure_callback=email_alert)
    glue_trigger.append(a)


# Load data from S3 to Snowflake
def load_oxford_econ_data(**kwargs):
    env = Variable.get("env")
    task_instance = kwargs['task_instance']
    s = snowflake_audit()
    snf_schema = 'OXFORD_ECON'
    fileformat = 'CSV_FILE_FORMAT'
    sf_integration_region = '@'+env+'_RZ.OXFORD_ECON.STG_OXFORD_ECON'
    params = get_sf_connection()
    for x in table_list:
        table_name = x
        current_batch_id = task_instance.xcom_pull(key='Oxford Economics')
        try:
            cur = SnowflakeCursor(params)
            s.start_audit(cur, table_name, snf_schema,
                          dag.dag_id, 'load_oxford_econ_data')

            # 1. DELETE old data
            delete_sql = f"""
                        DELETE FROM {env}_RZ.{snf_schema}.{table_name}
                        WHERE SUBSTR(TO_VARCHAR(MONTH), 1, 4) BETWEEN {extraction_start_year} AND {extraction_end_year};
                        """
            logging.info(delete_sql)
            cur.execute(delete_sql)
            logging.info('Data deleted in Snowflake')

            # 2. COPY new raw data
            sql_copy = f"""COPY INTO {env}_RZ.{snf_schema}.{table_name}
                      FROM {sf_integration_region}/{table_name}/run_date={dt.now().strftime('%Y-%m-%d')}
                      file_format = (format_name = {env}_RZ.{snf_schema}.{fileformat})
                      MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;"""
            logging.info(sql_copy)
            cur.execute(sql_copy)
            logging.info('Data loaded to Snowflake')
            # Fetch COPY results
            copy_results = cur.fetchall()
            logging.info(f"COPY INTO raw results: {copy_results}")

            # 3. UPDATE to add batch_id and ETL timestamp
            sql_update = f"""
                UPDATE {env}_RZ.{snf_schema}.{table_name}
                SET
                    BATCH_ID = '{current_batch_id}',
                    ETL_INSERTED_TIMESTAMP = CURRENT_TIMESTAMP()
                WHERE BATCH_ID IS NULL
                OR ETL_INSERTED_TIMESTAMP IS NULL;
            """
            logging.info(sql_update)
            cur.execute(sql_update)
            logging.info("Batch ID and ETL timestamp added.")

            s.end_success_audit(copy_results)
            cur.close()
        except Exception as err:
            logging.error(err)
            s.end_failure_audit(err)
            raise err


# Create a new batch record for Oxford Economics run
def start_batch(**kwargs):
    env = Variable.get("env")
    params = get_sf_connection()
    snowflake_cur = SnowflakeCursor(params)
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, 'Oxford Economics')
    snowflake_cur.execute(get_batch_sql)
    batch_info = snowflake_cur.fetchall()
    start_date = batch_info[0][3]
    logging.info(start_date)
    LATZ = pytz.timezone('America/Chicago')
    end_date = dt.now(LATZ)
    batch = new_batch('Oxford Economics', start_date, end_date, 1)
    kwargs['ti'].xcom_push(key='Oxford Economics', value=batch.get('batch_id'))


start = DummyOperator(task_id="start_dag", dag=dag)

end = DummyOperator(task_id="end_dag", trigger_rule=TriggerRule.ONE_SUCCESS, dag=dag)

snowflake_load = PythonOperator(
    task_id='oxford_economics_snowflake_load',
    python_callable=load_oxford_econ_data,
    dag=dag,
    on_failure_callback=email_alert
)

start_oxford_econ_batch = PythonOperator(
    task_id='start_oxford_econ_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'oxford_economics'},
    provide_context=True, dag=dag
)

start >> glue_trigger >> start_oxford_econ_batch >> snowflake_load >> end
