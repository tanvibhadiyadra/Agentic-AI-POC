from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from snowflake.sqlalchemy import URL
from sqlalchemy import create_engine
import pandas as pd
import boto3
import logging
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from datetime import timedelta
from airflow.models import Variable


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}


env = Variable.get("env")


dag = DAG(
    'daily-sdlf-snowflake-workflow',
    default_args=default_args,
    schedule_interval='@daily',
    dagrun_timeout=timedelta(minutes=60),
    catchup=False,
    on_failure_callback=email_alert
)


def get_latest_successful_item_for_dataset(dataset_id):
    dynamodb = boto3.client('dynamodb', region_name='us-east-1')
    TABLE = 'sdlf_invh_ingestion_run_stats'
    SQL = (f"SELECT pk, sk, status, target_s3_path FROM {TABLE} WHERE pk = ?"
           " AND status = ? ORDER BY sk DESC")
    resp = dynamodb.execute_statement(Statement=SQL,
                                      Parameters=[{'S': dataset_id},
                                                  {'S': 'success'}])
    items = resp['Items']
    return items[0]


def get_sql_for_dataset(dataset_id):
    dynamodb = boto3.client('dynamodb', region_name='us-east-1')
    TABLE_SQL = 'sdlf_invh_curation_sql_for_snowflake'
    Sql = 'SELECT * FROM {} WHERE pk = ?'.format(TABLE_SQL)
    resp = dynamodb.execute_statement(Statement=Sql,
                                      Parameters=[{'S': dataset_id}])
    items = resp['Items']
    return items[0]


start = DummyOperator(task_id='Begin_execution', dag=dag)

end = DummyOperator(task_id='stop_execution', dag=dag)


# sdlf_glue_job_task_mcdr = GlueJobOperator(
#     task_id='sdlf_glue_job_task_mcdr',
#     job_name='datalake-mls-ingestor-{}-invh'.format(get_parameter()),
#     script_args={"enable-glue-datacatalog": 'True',
#                  "--p_table_name": 'sdlf_invh_ingestion_config_store',
#                  "--p_run_date_hour_override": 'N',
#                  "--p_run_date_hour": 'NA',
#                  "--p_mls_extract_id": 'mcdr',
#                  "--DAG_ID": dag.dag_id,
#                  "--TASK_ID": 'sdlf_glue_job_task_mcdr'},
#     dag=dag
# )

# sdlf_glue_job_task_mcds = GlueJobOperator(
#     task_id='sdlf_glue_job_task_mcds',
#     job_name='datalake-mls-ingestor-{}-invh'.format(get_parameter()),
#     script_args={"enable-glue-datacatalog": 'True',
#                  "--p_table_name": 'sdlf_invh_ingestion_config_store',
#                  "--p_run_date_hour_override": 'N',
#                  "--p_run_date_hour": 'NA',
#                  "--p_mls_extract_id": 'mcds',
#                  "--DAG_ID": dag.dag_id,
#                  "--TASK_ID": 'sdlf_glue_job_task_mcds'},
#     dag=dag,
#     on_failure_callback=email_alert
# )


sdlf_glue_job_task_mctds = GlueJobOperator(
    task_id='sdlf_glue_job_task_mctds',
    job_name=f"datalake-mls-ingestor-{env}-invh",
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'mctds',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_mctds'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_task_mctdr = GlueJobOperator(
    task_id='sdlf_glue_job_task_mctdr',
    job_name=f"datalake-mls-ingestor-{env}-invh",
    script_args={"enable-glue-datacatalog": 'True',
                 "--p_table_name": 'sdlf_invh_ingestion_config_store',
                 "--p_run_date_hour_override": 'N',
                 "--p_run_date_hour": 'NA',
                 "--p_mls_extract_id": 'mctdr',
                 "--DAG_ID": dag.dag_id,
                 "--TASK_ID": 'sdlf_glue_job_task_mctdr'},
    dag=dag,
    on_failure_callback=email_alert
)


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_value = env
    snf_acc_param = ssm_client.get_parameter(Name='/users/snowflake/account',
                                             WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')
    snf_user_param = ssm_client.get_parameter(Name='/users/snowflake/account/user',
                                              WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')
    snf_key_param = ssm_client.get_parameter(Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user':
               snf_user_value, 'snf_key': snf_key_value}
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    env_var['schema'] = 'MLS'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'
    if (env_value == 'qa'):
        env_var['database_curated'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database_curated'] = 'PROD_TZ'
    else:
        env_var['database_curated'] = 'DEV_TZ'
    return env_var


def copy_raw_data_to_snowflake(datasetid, table_raw, **kwargs):
    logging.info('Starting copy from S3 to snowflake')
    s = snowflake_audit()
    partition = kwargs['ti'].xcom_pull(task_ids=f'get_partition_{datasetid}', key='return_value')
    logging.info(partition)
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': f"svc_{sf_secret['env']}_etl_role"
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    task_id = 'python_snowflake_task'
    s.start_audit(snowflake_cur, table_raw,
                  sf_secret['schema'], dag.dag_id, task_id)
    sql1 = (f"copy into {env}_RZ.MLS.{table_raw}(json_data,timestamp,"
            "as_of_date_hr) from (select *,current_timestamp(),"
            f"'{partition}' from "
            f"@{env}_RZ.MLS.STG_SDLF_INGESTION_DNA/structured/dataengg/"
            f"{datasetid}/landing/) FILE_FORMAT =(FORMAT_NAME={env}_RZ.MLS.SDLF_RAW_DATA);")
    snowflake_cur.execute(sql1)
    res = snowflake_cur.fetchall()
    s.end_success_audit(res)
    snowflake_cur.close()


def sdlf_glue_job_transformed(table, datasetid, **kwargs):
    partition = kwargs['ti'].xcom_pull(task_ids=f'get_partition_{datasetid}', key='return_value')
    sdlf_glue_job_transformed_var = GlueJobOperator(
        task_id='sdlf_glue_job_transformed',
        job_name=f"datalake-sdlf-transformation-schema-changes-{env}-invh",
        script_location=f"s3://datalake-jobs-code-{env}-us-east-1-763084030621-invh/dna-datalake-glue/mls/",
        iam_role_name='datalake-glue-access-role',
        script_args={"enable-glue-datacatalog": 'True',
                     "--dataset": table,
                     "--as_of_date_hr": partition},
        dag=dag,
        on_failure_callback=email_alert
    )
    sdlf_glue_job_transformed_var.execute(kwargs)


def copy_data_to_curated_table(datasetid, **kwargs):
    logging.info('Starting copy from transformed view to curated table')
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    partition = kwargs['ti'].xcom_pull(task_ids=f'get_partition_{datasetid}', key='return_value')
    engine = create_engine(URL(
        user=sf_secret['snf_user'],
        password=sf_secret['snf_key'],
        account=sf_secret['snf_account'],
        role=f"svc_{sf_secret['env']}_etl_role",
        database=sf_secret['database_curated'],
        schema="mls",
        warehouse=sf_secret['warehouse']
    ))
    connection = engine.connect()
    date_filter = f" where as_of_date_hr = '{partition}'"

    ret_val = get_sql_for_dataset(datasetid)
    sql1 = ret_val['SQL']['S']
    sql1 = sql1 + date_filter
    df = pd.read_sql_query(sql1, connection)
    logging.info(len(df))
    df.to_sql("CURATED_MASTER_MLS_DATA", con=engine, if_exists='append',
              index=False, chunksize=16000)


def get_partition_date(datasetid):
    ret_val = get_latest_successful_item_for_dataset(datasetid)
    key = ret_val['target_s3_path']['S']
    a = key.split('/')
    partition = a[5]
    return partition


# invoke_dataflow_mcds = PythonOperator(
#     task_id="invoke_dataflow_mcds",
#     python_callable=copy_raw_data_to_snowflake,
#     provide_context=True,
#     op_kwargs={"datasetid": 'mcds', "table_raw":
#                'raw_charlotte_triad_sales'},
#     dag=dag,
#     on_failure_callback=email_alert
# )


# get_partition_mcds = PythonOperator(
#     task_id="get_partition_mcds",
#     python_callable=get_partition_date,
#     provide_context=True,
#     op_kwargs={"datasetid": 'mcds'},
#     dag=dag,
#     on_failure_callback=email_alert
# )

# copy_data_to_curated_mcds = PythonOperator(
#     task_id="copy_data_to_curated_mcds",
#     python_callable=copy_data_to_curated_table,
#     provide_context=True,
#     op_kwargs={"datasetid": 'mcds'},
#     dag=dag,
#     on_failure_callback=email_alert
# )

# sdlf_glue_job_transformed_python_mcds = PythonOperator(
#     task_id="sdlf_glue_job_transformed_python_mcds",
#     python_callable=sdlf_glue_job_transformed,
#     provide_context=True,
#     op_kwargs={"table": 'charlotte_triad_sales', 'datasetid': 'mcds'},
#     dag=dag,
#     on_failure_callback=email_alert
# )

# invoke_dataflow_mcdr = PythonOperator(
#     task_id="invoke_dataflow_mcdr",
#     python_callable=copy_raw_data_to_snowflake,
#     provide_context=True,
#     op_kwargs={"datasetid": 'mcdr', "table_raw": 'raw_charlotte_triad_rent'},
#     dag=dag,
#     on_failure_callback=email_alert
# )


# get_partition_mcdr = PythonOperator(
#     task_id="get_partition_mcdr",
#     python_callable=get_partition_date,
#     provide_context=True,
#     op_kwargs={"datasetid": 'mcdr'},
#     dag=dag,
#     on_failure_callback=email_alert
# )

# copy_data_to_curated_mcdr = PythonOperator(
#     task_id="copy_data_to_curated_mcdr",
#     python_callable=copy_data_to_curated_table,
#     provide_context=True,
#     op_kwargs={"datasetid": 'mcdr'},
#     dag=dag,
#     on_failure_callback=email_alert
# )

# sdlf_glue_job_transformed_python_mcdr = PythonOperator(
#     task_id="sdlf_glue_job_transformed_python_mcdr",
#     python_callable=sdlf_glue_job_transformed,
#     provide_context=True,
#     op_kwargs={"table": 'charlotte_triad_rent', 'datasetid': 'mcdr'},
#     dag=dag,
#     on_failure_callback=email_alert
# )


invoke_dataflow_mctds = PythonOperator(
    task_id="invoke_dataflow_mctds",
    python_callable=copy_raw_data_to_snowflake,
    provide_context=True,
    op_kwargs={"datasetid": 'mctds', "table_raw":
               'raw_charlotte_triangle_sales'},
    dag=dag,
    on_failure_callback=email_alert
)


invoke_dataflow_mctdr = PythonOperator(
    task_id="invoke_dataflow_mctdr",
    python_callable=copy_raw_data_to_snowflake,
    provide_context=True,
    op_kwargs={"datasetid": 'mctdr', "table_raw":
               'raw_charlotte_triangle_rent'},
    dag=dag,
    on_failure_callback=email_alert
)


get_partition_mctds = PythonOperator(
    task_id="get_partition_mctds",
    python_callable=get_partition_date,
    provide_context=True,
    op_kwargs={"datasetid": 'mctds'},
    dag=dag,
    on_failure_callback=email_alert
)

copy_data_to_curated_mctds = PythonOperator(
    task_id="copy_data_to_curated_mctds",
    python_callable=copy_data_to_curated_table,
    provide_context=True,
    op_kwargs={"datasetid": 'mctds'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_transformed_python_mctds = PythonOperator(
    task_id="sdlf_glue_job_transformed_python_mctds",
    python_callable=sdlf_glue_job_transformed,
    provide_context=True,
    op_kwargs={"table": 'charlotte_triangle_sales', 'datasetid': 'mctds'},
    dag=dag,
    on_failure_callback=email_alert
)


get_partition_mctdr = PythonOperator(
    task_id="get_partition_mctdr",
    python_callable=get_partition_date,
    provide_context=True,
    op_kwargs={"datasetid": 'mctdr'},
    dag=dag,
    on_failure_callback=email_alert
)

copy_data_to_curated_mctdr = PythonOperator(
    task_id="copy_data_to_curated_mctdr",
    python_callable=copy_data_to_curated_table,
    provide_context=True,
    op_kwargs={"datasetid": 'mctdr'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_transformed_python_mctdr = PythonOperator(
    task_id="sdlf_glue_job_transformed_python_mctdr",
    python_callable=sdlf_glue_job_transformed,
    provide_context=True,
    op_kwargs={"table": 'charlotte_triangle_rent', 'datasetid': 'mctdr'},
    dag=dag,
    on_failure_callback=email_alert
)


# start_mcds = DummyOperator(task_id='start_mcds', dag=dag)
# start_mcdr = DummyOperator(task_id='start_mcdr', dag=dag)
start_mctds = DummyOperator(task_id='start_mctds', dag=dag)
start_mctdr = DummyOperator(task_id='start_mctdr', dag=dag)

# end_mcds = DummyOperator(task_id='end_mcds', dag=dag)
# end_mcdr = DummyOperator(task_id='end_mcdr', dag=dag)
end_mctds = DummyOperator(task_id='end_mctds', dag=dag)
end_mctdr = DummyOperator(task_id='end_mctdr', dag=dag)


# start >> [start_mcds, start_mcdr, start_mctds, start_mctdr]
# start_mcds >> sdlf_glue_job_task_mcds >> get_partition_mcds
# get_partition_mcds >> invoke_dataflow_mcds
# invoke_dataflow_mcds >> sdlf_glue_job_transformed_python_mcds
# sdlf_glue_job_transformed_python_mcds >> copy_data_to_curated_mcds >> end_mcds
# start_mcdr >> sdlf_glue_job_task_mcdr >> get_partition_mcdr
# get_partition_mcdr >> invoke_dataflow_mcdr
# invoke_dataflow_mcdr >> sdlf_glue_job_transformed_python_mcdr
# sdlf_glue_job_transformed_python_mcdr >> copy_data_to_curated_mcdr >> end_mcdr
# start_mctds >> sdlf_glue_job_task_mctds >> get_partition_mctds
# get_partition_mctds >> invoke_dataflow_mctds
# invoke_dataflow_mctds >> sdlf_glue_job_transformed_python_mctds
# sdlf_glue_job_transformed_python_mctds >> copy_data_to_curated_mctds
# copy_data_to_curated_mctds >> end_mctds
# start_mctdr >> sdlf_glue_job_task_mctdr >> get_partition_mctdr
# get_partition_mctdr >> invoke_dataflow_mctdr
# invoke_dataflow_mctdr >> sdlf_glue_job_transformed_python_mctdr
# sdlf_glue_job_transformed_python_mctdr >> copy_data_to_curated_mctdr
# copy_data_to_curated_mctdr >> end_mctdr
# [end_mcds, end_mcdr, end_mctds, end_mctdr] >> end

start >> [start_mctds, start_mctdr]
start_mctds >> sdlf_glue_job_task_mctds >> get_partition_mctds
get_partition_mctds >> invoke_dataflow_mctds
invoke_dataflow_mctds >> sdlf_glue_job_transformed_python_mctds
sdlf_glue_job_transformed_python_mctds >> copy_data_to_curated_mctds
copy_data_to_curated_mctds >> end_mctds
start_mctdr >> sdlf_glue_job_task_mctdr >> get_partition_mctdr
get_partition_mctdr >> invoke_dataflow_mctdr
invoke_dataflow_mctdr >> sdlf_glue_job_transformed_python_mctdr
sdlf_glue_job_transformed_python_mctdr >> copy_data_to_curated_mctdr
copy_data_to_curated_mctdr >> end_mctdr
[end_mctds, end_mctdr] >> end
