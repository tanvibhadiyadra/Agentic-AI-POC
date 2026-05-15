from datetime import datetime, timedelta
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from custom.common.batch import new_batch
from airflow.models import Variable
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow import DAG
import logging
import pytz
import pendulum
from custom.common.aws_utility import aws_utility
import boto3
from botocore.exceptions import ClientError
import concurrent.futures
import time
from airflow.operators.python_operator import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "data-and-analytics",
    "start_date": pendulum.datetime(2025, 5, 1, tz="America/Chicago"),
    "provide_context": True,
    "retries": 1,
}

config = Variable.get(
    "yardi_replicate_flow_control",
    deserialize_json=True
)

schedule = config.get("schedule", "50 04 * * *")

dag = DAG(
    "edw-datalake-yardi-replicate-daily-etl-load",
    default_args=default_args,
    start_date=default_args["start_date"],
    max_active_runs=1,
    schedule_interval=schedule,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    catchup=False
)


def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


# function to get information about snowflake client
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')
    logging.info('Getting env info')
    env_value = Variable.get('env')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    env_var = {'env': env_value,
               "snf_account": ssm_params.get('/users/snowflake/account'),
               "snf_user": ssm_params.get('/users/snowflake/account/user'),
               "snf_key": ssm_params.get('/users/snowflake/account/password')}

    # setting enviroment variable
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'IMG_MAIN'
    env_var['database'] = f'{env_value}_CZ'.upper()
    return env_var


def start_batch(**kwargs):
    sf_secret = get_snowflake_info()
    cursor = set_connection_to_snowflake(sf_secret)
    env = sf_secret['env']

    source_name = "YARDI_REPLICATE"
    get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, source_name)
    cursor.execute(get_batch_sql)
    batch_info = cursor.fetchall()

    if not batch_info:
        start_date = "1990-01-01 00:00:00.000"
    else:
        start_date = batch_info[0][3]

    logging.info(f"Start date: {start_date}")
    LATZ = pytz.timezone('America/Los_Angeles')
    end_date = datetime.now(LATZ)

    batch = new_batch(source_name, start_date, end_date, 1)
    logging.info(f"Batch ID: {batch.get('batch_id')}")
    kwargs['ti'].xcom_push(key=source_name, value=batch.get('batch_id'))


def monitor_glue_job(client, gluejobname, run_id):
    """
    Monitors the Glue job status until completion.

    :param client: Boto3 Glue client.
    :param gluejobname: The name of the Glue job.
    :param run_id: The Glue job run ID.
    :return: The final status of the Glue job.
    """
    get_job_info = client.get_job_run(
        JobName=gluejobname, RunId=run_id)
    status = get_job_info['JobRun']['JobRunState']
    logging.info(f"Job Status: {status}")

    while status not in ['STOPPED', 'FAILED', 'SUCCEEDED']:
        time.sleep(30)
        get_job_info = client.get_job_run(
            JobName=gluejobname, RunId=run_id)
        status = get_job_info['JobRun']['JobRunState']
        logging.info(f"Job Status: {status}")

    return status


# Main function to run jobs in parallel and wait for completion
def run_glue_jobs_in_parallel(no_of_partitions, job_name, arguments):
    partiton_no_list = list(range(0, int(no_of_partitions)))
    job_run_ids = []

    def start_glue_job(job_name, arguments, partition_no):
        try:
            arguments['--NO_OF_PARTITIONS'] = str(no_of_partitions)
            arguments['--PARTITION_NO'] = str(partition_no)
            session = boto3.session.Session()
            glue_client = session.client('glue')
            job_run_id = glue_client.start_job_run(JobName=job_name,
                                                   Arguments=arguments)
            return job_run_id['JobRunId']
        except ClientError as e:
            raise Exception(f"client error in run_glue_job: {e.__str__()}")
        except Exception as e:
            raise Exception(f"Unexpected error in run_glue_job: {e.__str__()}")

    # Run Glue jobs in parallel using ThreadPoolExecutor
    with concurrent.futures.ThreadPoolExecutor() as executor:
        future_to_year = {executor.submit(start_glue_job, job_name,
                                          arguments.copy(),
                                          partition_no): partition_no for partition_no in partiton_no_list}

        # Collect job run IDs
        for future in concurrent.futures.as_completed(future_to_year):
            partition_no = future_to_year[future]
            try:
                job_run_id = future.result()
                job_run_ids.append((partition_no, job_run_id))
                logging.info(f"Job for partition no {partition_no} started with {job_run_id}")
            except Exception as exc:
                raise Exception(f"Job for partition no {partition_no} failed to start: {exc}")

    # Check status of all jobs
    client = boto3.client('glue', region_name='us-east-1')
    for partion_no, job_run_id in job_run_ids:
        status = monitor_glue_job(client, job_name, job_run_id)
        if status != 'SUCCEEDED':
            raise Exception(f"Job for {partion_no} failed with status: {status}")
        logging.info(f"Job for partition {partion_no} completed with status: {status}")


def delete_s3_files(bucket_name, prefix):
    """
    Generic function to delete files of a certain type from a specific S3 directory.

    :param bucket_name: Name of the S3 bucket
    :param prefix: Directory in the S3 bucket (e.g., 'folder/subfolder/')
    """
    s3 = boto3.client('s3')

    # List objects in the specified S3 directory
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=prefix)

    # Check if there are any files in the directory
    if response["KeyCount"] != 0:
        files_in_folder = response["Contents"]
        files_to_delete = []
        for f in files_in_folder:
            files_to_delete.append({"Key": f["Key"]})
        logging.info("files to delete " + str(files_to_delete))
        delete_response = s3.delete_objects(
            Bucket=bucket_name,
            Delete={"Objects": files_to_delete}
        )
        logging.info("Delete response is " + str(delete_response))
    else:
        logging.info(f"No files found in {prefix}")


def get_snowflake_values(env):
    snowflake_config = {
        'dev': {'database': 'DEV_RZ'},
        'qa': {'database': 'QA_RZ'},
        'prod': {'database': 'PROD_RZ'}
    }[env.lower()]
    database_name = snowflake_config['database']

    snf_database = database_name
    snf_schema = Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE")
    snf_stg_schema = 'YARDI_STAGING'
    return snf_database, snf_schema, snf_stg_schema


def get_snowflake_cursor(env):
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    if env.upper() in ["DEV", "QA"]:
        snf_warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        snf_warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'
    snf_role = f"SVC_{env.upper()}_ETL_ROLE"
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

    # Parameters to retrieve from SSM
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': snf_warehouse,
              'database': snf_database,
              'schema': snf_schema,
              'snowflake_role': snf_role
              }

    cursor = SnowflakeCursor(params)
    return cursor


def run_prospect_lookup():
    edwprospect_params = Variable.get("edwprospect_lookup_load_params", default_var={}, deserialize_json=True)
    no_of_partitions = edwprospect_params.get('no_of_partitions')
    env = Variable.get("env").lower()
    delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/prospect_decrypted/')
    job_name = f'edw-datalake-yardi-prospect-lookup-{env}-invh'
    arguments = {'--DAG_ID': dag.dag_id,
                 '--TASK_ID': 'load_prospect_lookup_table'}
    run_glue_jobs_in_parallel(no_of_partitions, job_name, arguments)

    cursor = get_snowflake_cursor(env)
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
    query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
            "PROSPECTLOOKUP()"
    cursor.execute(query)
    cursor.close()


def check_flag(flag_name, true_task_id, false_task_id):
    flow_cfg = config.get("flow", {})
    value = flow_cfg.get(flag_name, "yes").lower()
    return true_task_id if value == "yes" else false_task_id


skip_ingestion = EmptyOperator(task_id="skip_ingestion")
skip_dbt = EmptyOperator(task_id="skip_dbt")
skip_adhoc = EmptyOperator(task_id="skip_adhoc")

ingestion_gate = BranchPythonOperator(
    task_id="ingestion_gate",
    python_callable=lambda: check_flag("ingestion", "run_ingestion", "skip_ingestion")
)

dbt_gate = BranchPythonOperator(
    task_id="dbt_gate",
    python_callable=lambda: check_flag("dbt_trigger", "run_dbt", "skip_dbt")
)

adhoc_gate = BranchPythonOperator(
    task_id="adhoc_gate",
    python_callable=lambda: check_flag("adhoc", "run_adhoc", "skip_adhoc")
)

# dummy operator tasks
start_task = DummyOperator(
    task_id='start_task',
    dag=dag
)

end_task = DummyOperator(
    task_id='end_task',
    dag=dag
)

start_batch_task = PythonOperator(
    task_id='start_batch_task',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'YARDI_REPLICATE'},
    provide_context=True,
    dag=dag
)

prospect_dbt_jobs = DBTOperator(
    task_id='prospect_dbt_jobs',
    job_name=f"yardi-prospect-job-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select tag:"yardi_replicate_decrypt" --vars '{"yardi_replicate_batch_id": "{{ti.xcom_pull(key="YARDI_REPLICATE")}}"}' '''
    ],
    dag=dag,
    timeout=5400,
    check_interval=120,
)

edw_dbt_job_task = DBTOperator(
    task_id='edw_dbt_jobs',
    job_name=f"yardi-edw-job-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select tag:"yardi_replicate_edw" --vars '{"yardi_replicate_batch_id": "{{ti.xcom_pull(key="YARDI_REPLICATE")}}"}' '''
    ],
    dag=dag,
    timeout=5400,
    check_interval=120,
)

non_edw_dbt_job_task = DBTOperator(
    task_id='non_edw_dbt_jobs',
    job_name=f"yardi-non-edw-job-{Variable.get('env')}-invh",
    steps_override=[
        '''dbt run --select tag:"yardi_replicate_non_edw" --vars '{"yardi_replicate_batch_id": "{{ti.xcom_pull(key="YARDI_REPLICATE")}}"}' '''
    ],
    dag=dag,
    timeout=5400,
    check_interval=120,
)

load_prospect_lookup_table = PythonOperator(
    task_id='load_prospect_lookup_table',
    python_callable=run_prospect_lookup,
    retries=1,
    provide_context=True,
    dag=dag
)

debt_reporting_dag = TriggerDagRunOperator(
    task_id='debt_reporting_dag',
    trigger_dag_id='edw-debt-reporting-dag',
    dag=dag,
    wait_for_completion=False
)

run_dbt_dag = TriggerDagRunOperator(
    task_id='run_dbt_dag',
    trigger_dag_id='edw-dbt-transformation-load',
    dag=dag,
    wait_for_completion=True
)

budget_trigger_var = Variable.get("budget_planning_trigger_flag")

if budget_trigger_var == 'True':
    trigger_budget_planning_dag = TriggerDagRunOperator(
        task_id="trigger_budget_planning_dag",
        trigger_dag_id="edw-budget-planning-automation",
        wait_for_completion=False,
        dag=dag
    )
else:
    trigger_budget_planning_dag = DummyOperator(
        task_id="trigger_budget_planning_dag",
        dag=dag
    )
trigger_lpm_workflow_dag = TriggerDagRunOperator(
    task_id="trigger_lpm_workflow_dag",
    trigger_dag_id="lpm-workflow",
    conf={
        'source_dag': 'edw-yardi-replicate'
    },
    wait_for_completion=False,
    dag=dag
)

trigger_property_domain_workflow_dag = TriggerDagRunOperator(
    task_id="trigger_property_domain_workflow_dag",
    trigger_dag_id="property_domain_workflow",
    wait_for_completion=False,
    dag=dag
)

trigger_propertytenanthistory_dag = TriggerDagRunOperator(
    task_id="trigger_propertytenanthistory_dag",
    trigger_dag_id="edw-adhoc-propertytenanthistory",
    wait_for_completion=False,
    dag=dag
)

trigger_conservicepir_dag = TriggerDagRunOperator(
    task_id="trigger_conservicepir_dag",
    trigger_dag_id="edw-adhoc-conservicepir",
    wait_for_completion=False,
    dag=dag
)

trigger_property_information_report_dag = TriggerDagRunOperator(
    task_id="trigger_property_information_report_dag",
    trigger_dag_id="edw-adhoc-property-information-report",
    wait_for_completion=False,
    dag=dag
)

trigger_rmis_monthly_dag = TriggerDagRunOperator(
    task_id="trigger_rmis_monthly_dag",
    trigger_dag_id="edw-adhoc-rmis-monthly",
    wait_for_completion=False,
    dag=dag
)

trigger_duplicate_pk_checks_dag = TriggerDagRunOperator(
    task_id="trigger_duplicate_pk_checks_dag",
    trigger_dag_id="edw-duplicate-pk-checks",
    wait_for_completion=False,
    dag=dag
)

trigger_main_dag = TriggerDagRunOperator(
    task_id="trigger_main_dag",
    trigger_dag_id="edw-datalake-yardi-daily-etl-load",
    wait_for_completion=False,
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag
)

# --- Start of Pipeline ---
start_task >> ingestion_gate

# Dummy anchors for branching
run_ingestion = EmptyOperator(task_id="run_ingestion")
run_dbt = EmptyOperator(task_id="run_dbt")
run_adhoc = EmptyOperator(task_id="run_adhoc")

# INGESTION FLOW
ingestion_gate >> run_ingestion
ingestion_gate >> skip_ingestion

run_ingestion >> [load_prospect_lookup_table, start_batch_task]

# Prospect flow (part of ingestion)
load_prospect_lookup_table >> prospect_dbt_jobs

# Batch flow (part of ingestion)
start_batch_task >> [edw_dbt_job_task, non_edw_dbt_job_task, prospect_dbt_jobs]

# DBT trigger
[prospect_dbt_jobs, edw_dbt_job_task, non_edw_dbt_job_task] >> dbt_gate

dbt_gate >> run_dbt
dbt_gate >> skip_dbt
skip_dbt >> trigger_main_dag

# main dag triggering
skip_ingestion >> trigger_main_dag
run_dbt_dag >> trigger_main_dag

run_dbt >> run_dbt_dag

# ADHOC downstream
run_dbt_dag >> adhoc_gate

adhoc_gate >> run_adhoc
adhoc_gate >> skip_adhoc

run_adhoc >> [
    debt_reporting_dag,
    trigger_budget_planning_dag,
    trigger_propertytenanthistory_dag,

    trigger_conservicepir_dag,
    trigger_property_information_report_dag,
    trigger_rmis_monthly_dag,
    trigger_duplicate_pk_checks_dag
]

trigger_budget_planning_dag >> trigger_lpm_workflow_dag >> trigger_property_domain_workflow_dag

[
    debt_reporting_dag,
    trigger_property_domain_workflow_dag,
    trigger_propertytenanthistory_dag,

    trigger_conservicepir_dag,
    trigger_property_information_report_dag,
    trigger_rmis_monthly_dag,
    trigger_duplicate_pk_checks_dag
] >> end_task