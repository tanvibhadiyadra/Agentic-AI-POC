import logging
import time
import boto3
from custom.common.aws_utility import aws_utility
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.dummy import DummyOperator
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
import pendulum
from datetime import timedelta
from airflow.models import Variable
from custom.common.snowflake_audit import snowflake_audit
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from botocore.exceptions import ClientError
import concurrent.futures
from airflow.exceptions import AirflowException
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule


def check_s3_files_have_data(bucket_name, prefix):
    """
    Check if files in an S3 bucket location contain data.
    Args:
        bucket_name (str): The name of the S3 bucket.
        prefix (str): The folder or file prefix in the S3 bucket.
    Returns:
        bool: True if at least one file contains data, False otherwise.
    """
    s3_client = boto3.client('s3')

    try:
        # List all objects under the specified prefix
        response = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=prefix)

        if 'Contents' not in response:
            logging.info(f"No files found in bucket '{bucket_name}' with prefix '{prefix}'.")
            return False

        # Check the size of each file
        for obj in response['Contents']:
            file_size = obj['Size']
            if file_size > 0:
                logging.info(f"File '{obj['Key']}' contains data (size: {file_size} bytes).")
                return True
            else:
                logging.info(f"File '{obj['Key']}' is empty (size: {file_size} bytes).")

        # If no file contains data
        return False

    except Exception as e:
        logging.error(f"An error occurred: {str(e)}")
        return False


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,  # Global retry configuration for the entire DAG
    'retry_delay': timedelta(minutes=2),  # Delay between retry attempts
    'retry_on_timeout': True
}

dag = DAG(
    'edw-datalake-yardi-daily-etl-load',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=20,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    tags=["Financial_dag"]
)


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
              'schema': Variable.get("YARDI_SOURCE_SCHEMA", default_var="YARDI_REPLICATE"),
              'snowflake_role': snf_role
              }

    cursor = SnowflakeCursor(params)
    return cursor


def get_from_to_date(table_requested):
    logging.info('Extracting date')
    env = Variable.get("env")

    # Getting the snowflake cursor and the values depending on the env
    cursor = get_snowflake_cursor(env)
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

    cursor.execute(
        "select JOB_FROM from " + snf_database + "." + snf_stg_schema +
        "." + "GLUE_DATE_PARAMS where JOB_TABLE ='" + table_requested +
        "';")
    JOB_FROM = cursor.fetchone()[0]
    logging.info(JOB_FROM)
    cursor.execute("select JOB_TO from " + snf_database + "." +
                   snf_stg_schema + "." +
                   "GLUE_DATE_PARAMS where JOB_TABLE ='" +
                   table_requested + "';")
    JOB_TO = cursor.fetchone()[0]
    logging.info(JOB_TO)
    cursor.execute(
        "select JOB_RUN from " + snf_database + "." + snf_stg_schema +
        "." + "GLUE_DATE_PARAMS where JOB_TABLE ='" + table_requested +
        "';")
    JOB_RUN = cursor.fetchone()[0]
    logging.info(JOB_RUN)

    cursor.execute(
        "select JOB_MONTH from " + snf_database + "." + snf_stg_schema +
        "." + "GLUE_DATE_PARAMS where JOB_TABLE ='" + table_requested +
        "';")
    JOB_MONTH = cursor.fetchone()[0]
    logging.info(JOB_MONTH)
    logging.info('passing data params')
    cursor.close()
    # return start and end dates
    return JOB_FROM, JOB_TO, env, JOB_RUN, JOB_MONTH


def call_table_sp(table_requested):
    logging.info(f'Calling the SP for {table_requested}')

    # Getting the snowflake cursor and the values depending on the env
    env = Variable.get("env")
    cursor = get_snowflake_cursor(env)
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
    s = snowflake_audit()
    s.start_audit(cursor, table_requested, snf_schema,
                  dag.dag_id, 'copy_data')
    query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
            table_requested + "()"
    cursor.execute(query)
    cursor.close()
    logging.info(f'Completed calling SP for {table_requested}')


def update_job_params(table_requested):

    # Getting the snowflake cursor and the values depending on the env
    env = Variable.get("env")
    cursor = get_snowflake_cursor(env)
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)

    logging.info(f'updating the job params for the table {table_requested}')
    cursor.execute("CALL " + snf_database + "." + snf_stg_schema +
                   ".SP_UPDATE_JOB_PARAMS('" + table_requested + "')")
    cursor.close()
    logging.info(f'Updated  the job params for the table {table_requested}')


def run_job_for_table(job_type, table_name, job_prefix,
                      task_id, incremental=False, **kwargs):
    """
    Runs a  job for the given table and monitors its status.

    :param job_type: Type of job.
    :param table_name: Name of the table.
    :param job_prefix: The prefix of the Glue job name.
    :param task_id: The unique task identifier for the Glue job.
    :param incremental: If the job requires date parameters.
    """

    # Get environment and run status based on the type of job
    JOB_FROM, JOB_TO, env, JOB_RUN, JOB_MONTH = get_from_to_date(table_name)
    env = env.lower()

    if JOB_RUN == 'Y':
        gluejobname = f'edw-datalake-yardi-{job_prefix}-{env}-invh'

        # Prepare arguments for Glue job
        arguments = {
            '--DAG_ID': kwargs['dag'].dag_id,
            '--TASK_ID': task_id
        }
        if incremental:
            arguments['--FROM_DATE'] = str(JOB_FROM)
            arguments['--TO_DATE'] = str(JOB_TO)

        if table_name in ('EDWTENANTAGING', 'GLDETAIL6M', 'TRANSRCHARGE'):
            arguments['--JOB_MONTH'] = str(JOB_MONTH)

        try:
            # Glue Job Operator
            run_glue_job = GlueJobOperator(
                task_id=task_id,
                job_name=gluejobname,
                script_args=arguments,
                region_name='us-east-1',
                wait_for_completion=True
            )

            run_glue_job.execute(context=kwargs)
        except Exception as e:
            # Log the error with details
            logging.error(f"An error occurred during the Glue job execution: {str(e)}")
            raise e

        logging.info(f'{job_type} complete')

        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', f'yardi-ingestion/{(table_name).lower()}/')
        if content_in_files:
            # Calling the particular table stored procedure
            call_table_sp(table_name)
        else:
            raise AirflowException("Intentionally failing the DAG at this point.")

        # Updating the job params table for the incremeatal load tables
        if incremental:
            update_job_params(table_name)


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


def run_glue_job_generic(table_name, job_prefix, incremental=False, **kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN, JOB_MONTH = get_from_to_date(table_name)
    env = env.lower()

    if JOB_RUN == 'Y':
        gluejobname = f'edw-datalake-yardi-{job_prefix}-{env}-invh'
        arguments = {
            '--DAG_ID': kwargs['dag'].dag_id,
            '--TASK_ID': kwargs['task'].task_id
        }
        if incremental:
            arguments['--FROM_DATE'] = str(JOB_FROM)
            arguments['--TO_DATE'] = str(JOB_TO)

        if table_name in ('EDWTENANTAGING', 'GLDETAIL6M', 'TRANSRCHARGE'):
            arguments['--JOB_MONTH'] = str(JOB_MONTH)

        operator = GlueJobOperator(
            task_id=kwargs['task'].task_id,
            job_name=gluejobname,
            script_args=arguments,
            region_name='us-east-1',
            wait_for_completion=True
        )
        operator.execute(context=kwargs)

        if incremental:
            update_job_params(table_name)


def run_snowflake_sp_generic(table_name, incremental=False, **kwargs):
    JOB_FROM, JOB_TO, env, JOB_RUN, JOB_MONTH = get_from_to_date(table_name)
    env = env.lower()

    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(
            f'datalake-data-and-analytics-{env}-invh',
            f'yardi-ingestion/{table_name.lower()}/'
        )
        if content_in_files:
            call_table_sp(table_name)
        else:
            raise AirflowException("Intentionally failing the DAG at this point.")


def run_glue_edwprospect():
    edwprospect_params = Variable.get("edwprospect_load_params", default_var={}, deserialize_json=True)
    no_of_partitions = edwprospect_params.get('no_of_partitions')
    JOB_FROM, JOB_TO, env, JOB_RUN, JOB_MONTH = get_from_to_date('EDWPROSPECT')
    if JOB_RUN == 'Y':
        env = Variable.get("env").lower()
        delete_s3_files(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/edwprospect/')
        job_name = f'edw-datalake-yardi-edwprospect-{env}-invh'
        arguments = {'--DAG_ID': dag.dag_id,
                     '--TASK_ID': 'load_edwprospect_table'}
        run_glue_jobs_in_parallel(no_of_partitions, job_name, arguments)


def run_sp_edwprospect():
    JOB_FROM, JOB_TO, env, JOB_RUN, JOB_MONTH = get_from_to_date('EDWPROSPECT')
    cursor = get_snowflake_cursor(env)
    snf_database, snf_schema, snf_stg_schema = get_snowflake_values(env)
    query = "CALL " + snf_database + "." + snf_stg_schema + ".SP_" + \
            "EDWPROSPECT()"
    if JOB_RUN == 'Y':
        content_in_files = check_s3_files_have_data(f'datalake-data-and-analytics-{env}-invh', 'yardi-ingestion/edwprospect/')
        if content_in_files:
            # Calling the particular table stored procedure
            cursor.execute(query)
        else:
            raise AirflowException("Intentionally failing the DAG at this point.")


def othertablegluesp(tablename):
    if tablename.lower() == "edwprospect":

        glue_task = PythonOperator(
            task_id="glue_edwprospect",
            python_callable=run_glue_edwprospect,
            retries=1,
            provide_context=True,
            dag=dag
        )
        sp_task = PythonOperator(
            task_id="sp_edwprospect",
            python_callable=run_sp_edwprospect,
            retries=1,
            provide_context=True,
            dag=dag
        )

    return glue_task, sp_task


def create_glue_sp_task_chain(dag):
    all_start_dummies = []
    all_end_dummies = []

    start_load_initial = DummyOperator(task_id="start_load_initial", dag=dag)
    end_load_start = DummyOperator(task_id="end_load_start", dag=dag)

    table_threads = [
        [  # Thread 1
            {'table': 'EDWCAMCHARG', 'prefix': 'edwcamcharg', 'incremental': False},
            {'table': 'UNIT', 'prefix': 'unit', 'incremental': False},
            {'table': 'PROPATTRIBUTES', 'prefix': 'propattributes', 'incremental': False},
            {'table': 'TRANSDAILYRCHARGE', 'prefix': 'transdailyrcharge', 'incremental': False},
            {'table': 'GLDETAILHACCT', 'prefix': 'gldetailhacct', 'incremental': False}
        ],
        [  # Thread 2
            {'table': 'TENANT', 'prefix': 'tenant', 'incremental': False},
            {'table': 'TENSTATUS', 'prefix': 'tenstatus', 'incremental': False},
            {'table': 'ADDR', 'prefix': 'addr', 'incremental': False}
        ],
        [  # Thread 3
            {'table': 'CHARGTYP', 'prefix': 'chargtyp', 'incremental': False},
            {'table': 'PROSPECT_HISTORY', 'prefix': 'prospect-history', 'incremental': False},
            {'table': 'BOOKS', 'prefix': 'books', 'incremental': False},
            {'table': 'ATTRIBUTEXREF', 'prefix': 'attributexref', 'incremental': False}
        ],
        [  # Thread 4
            {'table': 'EDWLEASEHISTORY', 'prefix': 'edwleasehistory', 'incremental': False},
            {'table': 'ACHDATA', 'prefix': 'achdata', 'incremental': False},
            {'table': 'ATTRIBUTENAME', 'prefix': 'attributename', 'incremental': False},
            {'table': 'TRANSRCHARGE', 'prefix': 'transrcharge', 'incremental': False}
        ],
        [  # Thread 5
            {'table': 'LISTPROP2', 'prefix': 'listprop2', 'incremental': False},
            {'table': 'FUND_DATA', 'prefix': 'fund-data', 'incremental': False},
            {'table': 'LABEL', 'prefix': 'label', 'incremental': False},
            {'table': 'ATTRIBUTEVALUE', 'prefix': 'attributevalue', 'incremental': False}
        ],
        [  # Thread 6
            {'table': 'EDWCAMRULE', 'prefix': 'edwcamrule', 'incremental': False},
            {'table': 'UNIT_STATUS', 'prefix': 'unit-status', 'incremental': False},
            {'table': 'TRANSPAYMENTTYPE', 'prefix': 'transpaymenttype', 'incremental': False}
        ],
        [  # Thread 7
            {'table': 'GLDETAIL6M', 'prefix': 'gldetail6m', 'incremental': False}
        ],
        [  # Thread 8
            {'table': 'EDWPERSON', 'prefix': 'edwperson', 'incremental': False},
            {'table': 'UNITTYPE', 'prefix': 'unittype', 'incremental': False},
            {'table': 'ITYPES', 'prefix': 'itypes', 'incremental': False},
            {'table': 'ACCT', 'prefix': 'acct', 'incremental': False}
        ],
        [  # Thread 9
            {'table': 'CREDITCHECKMITSDETAIL', 'prefix': 'creditcheckmitsdetail', 'incremental': False},
            {'table': 'PERSON_PET', 'prefix': 'person-pet', 'incremental': False},
            {'table': 'UNITBUT_ANCILLARYSERVICES', 'prefix': 'unitbut-ancillaryservices', 'incremental': False}
        ],
        [  # Thread 10
            {'table': 'EDWTENANTHISTORY', 'prefix': 'edwtenanthistory', 'incremental': False},
            {'table': 'PROPERTY', 'prefix': 'property', 'incremental': False},
            {'table': 'EDWTENANTAGING', 'prefix': 'edwtenantaging', 'incremental': False},
            {'table': 'ROOM', 'prefix': 'room', 'incremental': False}
        ],
        [  # Thread 11
            {'table': 'EDWPROSPECT', 'prefix': 'edwprospect', 'incremental': False}
        ]
    ]

    for thread_index, table_group in enumerate(table_threads):
        thread_start = DummyOperator(task_id=f"start_load_{thread_index + 1}", dag=dag)
        thread_end = DummyOperator(task_id=f"end_load_{thread_index + 1}", dag=dag)

        all_start_dummies.append(thread_start)
        all_end_dummies.append(thread_end)

        previous_task = thread_start

        for cfg in table_group:
            if cfg['table'] == 'EDWPROSPECT':
                glue_task, sp_task = othertablegluesp(cfg['table'])
            else:
                glue_task_id = f"glue_{cfg['prefix']}"
                sp_task_id = f"sp_{cfg['prefix']}"

                glue_task = PythonOperator(
                    task_id=glue_task_id,
                    python_callable=run_glue_job_generic,
                    retries=1,
                    op_kwargs={
                        'table_name': cfg['table'],
                        'job_prefix': cfg['prefix'],
                        'incremental': cfg['incremental']
                    },
                    provide_context=True,
                    dag=dag
                )

                sp_task = PythonOperator(
                    task_id=sp_task_id,
                    python_callable=run_snowflake_sp_generic,
                    retries=1,
                    op_kwargs={
                        'table_name': cfg['table'],
                        'incremental': cfg['incremental']
                    },
                    provide_context=True,
                    dag=dag
                )

            previous_task >> glue_task >> sp_task
            previous_task = sp_task

        previous_task >> thread_end

    for thread_start in all_start_dummies:
        start_load_initial >> thread_start
    for thread_end in all_end_dummies:
        thread_end >> end_load_start

    return start_load_initial, end_load_start


def load_param_table(**kwargs):
    run_job_for_table('PARAM', 'PARAM', 'param',
                      'load_param_table', incremental=False, **kwargs)


# ---------------------------------
# Read Main Control Flow Variable
# ---------------------------------

main_flow = Variable.get("yardi_main_flow_control", deserialize_json=True)


def check_flag(flag_name, run_task, skip_task):
    value = main_flow.get(flag_name, "yes").lower()
    return run_task if value == "yes" else skip_task


# =================================
# STAGE 1 : INGESTION
# =================================
start_load = EmptyOperator(
    task_id="start_load",
    dag=dag
)

ingestion_gate = BranchPythonOperator(
    task_id="ingestion_gate",
    python_callable=lambda: check_flag(
        "ingestion",
        "run_ingestion",
        "skip_ingestion"
    ),
    dag=dag
)

run_ingestion = EmptyOperator(
    task_id="run_ingestion",
    dag=dag
)

skip_ingestion = EmptyOperator(
    task_id="skip_ingestion",
    dag=dag
)

load_param_table_task = PythonOperator(
    task_id="load_param_table",
    python_callable=load_param_table,
    retries=1,
    dag=dag
)

# Glue chain
start_load_initial, end_load_start = create_glue_sp_task_chain(dag)

# 🔥 Ingestion Barrier (VERY IMPORTANT)
ingestion_complete = EmptyOperator(
    task_id="ingestion_complete",
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag
)

# =================================
# STAGE 2 : DBT
# =================================
dbt_gate = BranchPythonOperator(
    task_id="dbt_gate",
    python_callable=lambda: check_flag(
        "dbt_trigger",
        "run_dbt",
        "skip_dbt"
    ),
    dag=dag
)

run_dbt = EmptyOperator(
    task_id="run_dbt",
    dag=dag
)

skip_dbt = EmptyOperator(
    task_id="skip_dbt",
    dag=dag
)

run_dbt_dag = TriggerDagRunOperator(
    task_id="run_dbt_dag",
    trigger_dag_id="edw-dbt-transformation-load",
    wait_for_completion=True,
    dag=dag
)

# DBT Barrier
dbt_complete = EmptyOperator(
    task_id="dbt_complete",
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag
)

# =================================
# STAGE 3 : ADHOC
# =================================
adhoc_gate = BranchPythonOperator(
    task_id="adhoc_gate",
    python_callable=lambda: check_flag(
        "adhoc",
        "trigger_budget_planning_dag",
        "skip_adhoc"
    ),
    dag=dag
)

skip_adhoc = EmptyOperator(
    task_id="skip_adhoc",
    dag=dag
)

trigger_budget_planning_dag = TriggerDagRunOperator(
    task_id="trigger_budget_planning_dag",
    trigger_dag_id="edw-budget-planning-automation",
    wait_for_completion=False,
    dag=dag
)


trigger_property_domain_workflow_dag = TriggerDagRunOperator(
    task_id="trigger_property_domain_workflow_dag",
    trigger_dag_id="property_domain_workflow",
    wait_for_completion=False,
    dag=dag
)

trigger_interfacescreenxml_dag = TriggerDagRunOperator(
    task_id="trigger_interfacescreenxml_dag",
    trigger_dag_id="edw-datalake-yardi-interfacescreenxml",
    wait_for_completion=False,
    dag=dag
)

end_load = EmptyOperator(
    task_id="end_load",
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag
)

# =================================
# FLOW
# =================================

start_load >> ingestion_gate

# Ingestion paths
ingestion_gate >> run_ingestion >> load_param_table_task >> start_load_initial >> end_load_start >> ingestion_complete
ingestion_gate >> skip_ingestion >> ingestion_complete

# DBT starts only after ingestion resolved
ingestion_complete >> dbt_gate

# DBT paths
dbt_gate >> run_dbt >> run_dbt_dag >> dbt_complete
dbt_gate >> skip_dbt >> dbt_complete

# Adhoc starts only after DBT resolved
dbt_complete >> adhoc_gate

# Adhoc paths
adhoc_gate >> trigger_budget_planning_dag
adhoc_gate >> trigger_interfacescreenxml_dag
adhoc_gate >> skip_adhoc

trigger_budget_planning_dag >> trigger_property_domain_workflow_dag >> end_load

skip_adhoc >> end_load