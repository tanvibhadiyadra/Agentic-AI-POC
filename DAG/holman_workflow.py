import logging
import json
from datetime import datetime, timedelta
import traceback
import boto3
from airflow import DAG
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates

from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from custom.common.batch import new_batch
from custom.common.email_alert import email_alert


# Default Args
default_args = {
    "owner": "data-and-analytics",
    "depends_on_past": False,
    "start_date": airflow.utils.dates.days_ago(1),
    "provide_context": True,
    "retries": 0,
}

# DAG Definition
dag = DAG(
    "holman-workflow",
    default_args=default_args,
    catchup=False,
    schedule_interval="0 1 * * *",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert,
)


# FETCH CONFIG
def fetch_config(**kwargs):
    logging.info("Fetching full pipeline config")

    holman_pipeline_config = json.loads(Variable.get("holman_config"))

    kwargs["ti"].xcom_push(key="holman_pipeline_config", value=holman_pipeline_config)


# CREATE SINGLE BATCH
def start_batch(**kwargs):

    current_time = datetime.utcnow()
    start_time = current_time - timedelta(hours=1)

    batch = new_batch(
        "holman_workflow",
        start_time.strftime("%Y-%m-%d %H:%M:%S"),
        current_time.strftime("%Y-%m-%d %H:%M:%S"),
        1
    )

    kwargs["ti"].xcom_push(key="batch_id", value=batch.get("batch_id"))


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
            f"holman/errors/error_date={execution_date}/"
            f"{ti.task_id}_{datetime.now().strftime('%Y%m%d%H%M%S%f')}.json")
        s3 = boto3.resource('s3', region_name='us-east-1')
        s3object = s3.Object(
            'datalake-data-and-analytics-' + env + '-invh', file_name)
        s3object.put(Body=error_json_object)
    except Exception as err:
        logging.info(err)
        raise err


# SNOWFLAKE CONFIG (FIXED PARAM FORMAT)
def get_snowflake_info():

    ssm_client = aws_utility.create_client("ssm")
    env_value = Variable.get("env")

    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, "/users/snowflake/")

    env_var = {
        "snowflake_user": ssm_params.get("/users/snowflake/account/user"),
        "account": ssm_params.get("/users/snowflake/account"),
        "schema": "HOLMAN",
        "snowflake_role": f"SVC_{env_value.upper()}_ETL_ROLE",
    }

    if env_value.upper() == "PROD":
        env_var["warehouse"] = "SVC_PROD_ETL_S_WAREHOUSE"
        env_var["database"] = "PROD_RZ"
    elif env_value.upper() == "QA":
        env_var["warehouse"] = "SVC_ETL_S_WAREHOUSE"
        env_var["database"] = "QA_RZ"
    else:
        env_var["warehouse"] = "SVC_ETL_S_WAREHOUSE"
        env_var["database"] = "DEV_RZ"

    env_var["stage_location"] = f"@{env_var['database']}.{env_var['schema']}.STG_HOLMAN_DNA"
    env_var["file_format_name"] = f"{env_var['database']}.{env_var['schema']}.HOLMAN_JSON_RAWDATA"

    return env_var


# LOAD TO SNOWFLAKE
def load_to_snowflake(category, **kwargs):

    ti = kwargs["ti"]

    batch_id = ti.xcom_pull(key="batch_id")
    holman_pipeline_config = ti.xcom_pull(task_ids="fetch_config", key="holman_pipeline_config")
    config = holman_pipeline_config.get(category, {})

    rz_table = config.get("rz_table")

    sf_secret = get_snowflake_info()
    cursor = SnowflakeCursor(sf_secret)
    audit = snowflake_audit()

    try:
        snf_db = sf_secret["database"]
        snf_schema = sf_secret["schema"]
        stage_location = sf_secret["stage_location"]
        file_format_name = sf_secret["file_format_name"]

        filename = category + "_data_" + datetime.now().strftime('%Y%m%d%H') + ".json"

        sql_query = f"""
           COPY INTO {snf_db}.{snf_schema}.{rz_table}
            FROM (
                SELECT '{batch_id}', CURRENT_TIMESTAMP, *
                FROM {stage_location}/{category}/{filename})
            FILE_FORMAT = (FORMAT_NAME = {file_format_name});
        """

        audit.start_audit(cursor, rz_table, snf_schema, dag.dag_id, f"load_{category}")

        logging.info(sql_query)
        cursor.execute(sql_query)

        result = cursor.fetchall()
        audit.end_success_audit(result)

    except Exception as err:
        audit.end_failure_audit(err)
        raise err

    finally:
        cursor.close()


# UPDATE CDC FROM SNOWFLAKE
def update_cdc(category, **kwargs):

    logging.info(f"Updating CDC for {category}")

    ti = kwargs["ti"]

    holman_pipeline_config = ti.xcom_pull(task_ids="fetch_config", key="holman_pipeline_config")
    config = holman_pipeline_config.get(category, {})

    rz_table = config.get("rz_table")

    sf_secret = get_snowflake_info()
    cursor = SnowflakeCursor(sf_secret)

    try:
        snf_db = sf_secret["database"]
        snf_schema = sf_secret["schema"]

        max_cdc_sql = f"""
        SELECT TO_VARCHAR(
                    max(json_data:lastChangeDate::TIMESTAMP_TZ),
                    'YYYY-MM-DD"T"HH24:MI:SS.FF3"Z"'
                ) AS lastChangeDate
        FROM {snf_db}.{snf_schema}.{rz_table}
        """

        logging.info(max_cdc_sql)
        cursor.execute(max_cdc_sql)
        result = cursor.fetchone()
        max_cdc = result[0] if result else None
        logging.info(max_cdc)

        if max_cdc:
            full_config = json.loads(Variable.get("holman_config"))

            full_config[category]["load_type"] = "INCREMENTAL"
            full_config[category]["last_change_date"] = max_cdc

            Variable.set("holman_config", json.dumps(full_config))

            logging.info(f"CDC Updated for {category}: {max_cdc}")

    except Exception as err:
        logging.info(err)
        raise err

    finally:
        cursor.close()


# TASKS
start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)

fetch_config_task = PythonOperator(
    task_id="fetch_config",
    python_callable=fetch_config,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error,
)

start_batch_task = PythonOperator(
    task_id="start_batch",
    python_callable=start_batch,
    provide_context=True,
    dag=dag,
    on_failure_callback=handle_error,
)

run_dbt_task = DBTOperator(
    task_id='holman_dbt_job',
    job_name=f"holman-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:holman --vars '{"holman_batch_id": "{{ ti.xcom_pull(key="batch_id")}}"}' '''
    ],
    dag=dag, on_failure_callback=handle_error
)

# DYNAMIC TASK CREATION
env = Variable.get("env")
holman_config = json.loads(Variable.get("holman_config"))

category_glue_and_load_tasks = []

for category in holman_config.keys():

    glue_task = GlueJobOperator(
        task_id=f"{category}_glue_job",
        job_name=f"datalake-holman-{env}-invh",
        script_args={
            "--param_filename": f"{category}_data_{datetime.now().strftime('%Y%m%d%H')}.json",
            "--TASK_ID": f"{category}_glue_job",
            "--DAG_ID": dag.dag_id,
            "--api_url": f"/users/holman/{category}_url",
            "--api_name": f"{category}",
            "--load_type": f"{{{{ ti.xcom_pull(task_ids='fetch_config', key='holman_pipeline_config')['{category}']['load_type'] }}}}",
            "--lastChangeDate": f"{{{{ ti.xcom_pull(task_ids='fetch_config', key='holman_pipeline_config')['{category}']['last_change_date'] }}}}"
        },
        dag=dag,
        on_failure_callback=handle_error,
    )

    load_task = PythonOperator(
        task_id=f"load_{category}",
        python_callable=load_to_snowflake,
        op_kwargs={"category": category},
        provide_context=True,
        dag=dag,
        on_failure_callback=handle_error,
    )

    cdc_task = PythonOperator(
        task_id=f"update_cdc_{category}",
        python_callable=update_cdc,
        op_kwargs={"category": category},
        provide_context=True,
        dag=dag,
        on_failure_callback=handle_error,
    )

    # PARALLEL FLOW
    start_batch_task >> glue_task >> load_task >> cdc_task
    category_glue_and_load_tasks.append(cdc_task)


# DAG FLOW
start >> fetch_config_task >> start_batch_task
category_glue_and_load_tasks >> run_dbt_task >> end
