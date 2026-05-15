from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import boto3
import logging
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.models import Variable
from datetime import datetime


default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': datetime(2023, 4, 11),
    'provide_context': True,
    'retries': 0
}

session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
environment = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'datalake-glue-access-role'
sdlf_ingestion_glue_job_name = f'datalake-mls-ingestor-{environment}-invh'
sdlf_glue_job_name = ('datalake-sdlf-transformation-schema-changes-'
                      f'{environment}-invh')
sdlf_script_location = (f"s3://datalake-jobs-code-{environment}-invh/dna-"
                        "datalake-glue/mls/")
TABLE = 'sdlf_invh_ingestion_run_stats'
TABLE_SQL = 'sdlf_invh_curation_sql_for_snowflake'
datasets = Variable.get("mls_datasets_historical", deserialize_json=True)


dag = DAG(
    'mls_workflow_historical',
    default_args=default_args,
    catchup=False,
    params={"p_run_date_hour_override": 'N',
            "p_run_date_hour": 'NA'},
    on_failure_callback=email_alert
)


def get_latest_successful_item_for_dataset(dataset_id):
    dynamodb = boto3.client('dynamodb', region_name='us-east-1')
    SQL = (f"SELECT pk, sk, status, target_s3_path FROM {TABLE} WHERE pk = ?"
           " AND status = ? ORDER BY sk DESC")
    resp = dynamodb.execute_statement(Statement=SQL,
                                      Parameters=[{'S': dataset_id},
                                                  {'S': 'success'}])
    items = resp['Items']
    return items[0]


def get_sql_for_dataset(dataset_id):
    dynamodb = boto3.client('dynamodb', region_name='us-east-1')
    Sql = 'SELECT * FROM {} WHERE pk = ?'.format(TABLE_SQL)
    resp = dynamodb.execute_statement(Statement=Sql,
                                      Parameters=[{'S': dataset_id}])
    items = resp['Items']
    return items[0]


start_exe = DummyOperator(task_id='Begin_curated', dag=dag)

end_exe = DummyOperator(task_id='stop_curated', dag=dag)


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')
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
    env_var['warehouse'] = 'AWS_WH'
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
              'snowflake_role': 'sysadmin'
              }
    snowflake_cur = SnowflakeCursor(params)
    env = sf_secret['env']
    task_id = 'python_snowflake_task'
    s.start_audit(snowflake_cur, table_raw,
                  sf_secret['schema'], dag.dag_id, task_id)
    sql1 = (f"copy into {env}_RZ.MLS.{table_raw}(json_data,timestamp,"
            "as_of_date_hr) from (select *,current_timestamp(),"
            f"'{partition}' from "
            f"@{env}_RZ.MLS.STG_SDLF_INGESTION/structured/dataengg/"
            f"{datasetid}/landing/) FILE_FORMAT =(FORMAT_NAME=SDLF_RAW_DATA);")
    snowflake_cur.execute(sql1)
    res = snowflake_cur.fetchall()
    s.end_success_audit(res)
    snowflake_cur.close()


def sdlf_glue_job_transformed(table, datasetid, **kwargs):
    partition = kwargs['ti'].xcom_pull(task_ids=f'get_partition_{datasetid}', key='return_value')
    sdlf_glue_job_transformed_var = GlueJobOperator(
        task_id='sdlf_glue_job_transformed',
        job_name=sdlf_glue_job_name,
        script_location=sdlf_script_location,
        iam_role_name=glue_iam_role,
        script_args={"enable-glue-datacatalog": 'True',
                     "--dataset": table,
                     "--as_of_date_hr": partition},
        dag=dag,
        on_failure_callback=email_alert
    )
    sdlf_glue_job_transformed_var.execute(kwargs)


def copy_data_to_curated_table(datasetid, **kwargs):
    logging.info('Starting copy from transformed view to curated table')
    s = snowflake_audit()
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    partition = kwargs['ti'].xcom_pull(task_ids=f'get_partition_{datasetid}', key='return_value')

    logging.info(partition)
    sf_secret = get_snowflake_info(client)
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database_curated'],
              'schema': sf_secret['schema'],
              'snowflake_role': 'sysadmin'
              }
    snowflake_cur = SnowflakeCursor(params)
    task_id = 'python-snowflake-transformed-to-curated'
    s.start_audit(snowflake_cur, "CURATED_MASTER_MLS_DATA",
                  sf_secret['schema'], dag.dag_id, task_id)
    date_filter = f" where as_of_date_hr = '{partition}'"

    ret_val = get_sql_for_dataset(datasetid)
    if datasetid == 'mads' or datasetid == 'madr':
        ret_common_val = get_sql_for_dataset('common_sql_atlanta')
    else:
        ret_common_val = get_sql_for_dataset('common_sql')
    sql1 = ret_val['SQL']['S']
    sql1 = sql1 + date_filter
    common_sql = ret_common_val['SQL']['S']
    query = common_sql.format(sql1)
    snowflake_cur.execute(query)
    res = snowflake_cur.fetchall()
    s.end_success_audit(res)
    snowflake_cur.close()


def get_partition_date(datasetid):
    ret_val = get_latest_successful_item_for_dataset(datasetid)
    key = ret_val['target_s3_path']['S']
    a = key.split('/')
    partition = a[4]
    return partition


def invloke_flow(args):
    datasetid = args['dataset'].split('_')[0][0:4]
    sdlf_glue_job_task = GlueJobOperator(
        task_id=f"sdlf_glue_job_task_{args['dataset']}",
        job_name=sdlf_ingestion_glue_job_name,
        script_args={"enable-glue-datacatalog": 'True',
                     "--p_table_name": 'sdlf_invh_ingestion_config_store',
                     "--p_run_date_hour_override": '{{ dag_run.conf["p_run_date_hour_override"] if dag_run else "N" }}',
                     "--p_run_date_hour": '{{ dag_run.conf["p_run_date_hour"] if dag_run else "NA" }}',
                     "--p_mls_extract_id": args['dataset'],
                     "--DAG_ID": dag.dag_id,
                     "--TASK_ID": f"sdlf_glue_job_task_{args['dataset']}"},
        dag=dag,
        on_failure_callback=email_alert
    )

    invoke_dataflow = PythonOperator(
        task_id=f"invoke_dataflow_{args['dataset']}",
        python_callable=copy_raw_data_to_snowflake,
        provide_context=True,
        op_kwargs={"datasetid": datasetid, "table_raw":
                   f"raw_{args['table']}"},
        dag=dag,
        on_failure_callback=email_alert
    )

    get_partition = PythonOperator(
        task_id=f"get_partition_{args['dataset']}",
        python_callable=get_partition_date,
        provide_context=True,
        op_kwargs={"datasetid": datasetid},
        dag=dag,
        on_failure_callback=email_alert
    )

    sdlf_glue_job_transformed_python = PythonOperator(
        task_id=f"sdlf_glue_job_transformed_python_{args['dataset']}",
        python_callable=sdlf_glue_job_transformed,
        provide_context=True,
        op_kwargs={"table": args['table'], "datasetid": datasetid},
        dag=dag,
        on_failure_callback=email_alert
    )

    start = DummyOperator(task_id=f"start_{args['dataset']}", dag=dag)

    end = DummyOperator(task_id=f"end_{args['dataset']}", dag=dag)

    return start >> sdlf_glue_job_task >> get_partition >> invoke_dataflow >> sdlf_glue_job_transformed_python >> end


def curated_flow(datasets):
    tasks = list()
    for i in range(0, len(datasets)):
        datasetid = datasets[i]['dataset'].split('_')[0][0:4]
        copy_data_to_curated = PythonOperator(
            task_id=f"copy_data_to_curated_{datasets[i]['dataset']}",
            python_callable=copy_data_to_curated_table,
            provide_context=True,
            op_kwargs={"datasetid": datasetid},
            dag=dag,
            on_failure_callback=email_alert
        )
        if i > 0:
            tasks[i - 1] >> copy_data_to_curated
        tasks.append(copy_data_to_curated)
    return tasks


if len(datasets) == 0:
    start_exe >> end_exe
else:
    curated_tasks = curated_flow(datasets)
    next_tasks = [invloke_flow(args) for args in datasets]

    next_tasks >> start_exe >> curated_tasks[0]
    curated_tasks[-1] >> end_exe
