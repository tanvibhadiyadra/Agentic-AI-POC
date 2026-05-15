from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import json
from datetime import datetime, timedelta
from custom.common.email_alert import email_alert
from custom.common.batch import new_batch
from custom.common.aws_utility import aws_utility
from airflow.models import Variable
from custom.common.snowflake_audit import snowflake_audit
import logging
from custom.common.snowflake_utility import SnowflakeCursor
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

# Default DAG arguments
default_args = {'owner': 'data-and-analytics',
                'depends_on_past': False,
                'start_date': airflow.utils.dates.days_ago(1),
                'provide_context': True,
                'retries': 2}

# Defining the DAG
dag = DAG('ih-syndication-properties-workflow',
          default_args=default_args,
          catchup=False,
          schedule_interval='0 0,4,8,12,16,20 * * *',
          max_active_runs=1,
          dagrun_timeout=timedelta(minutes=30),
          on_failure_callback=email_alert,
          params={
              'syndication_workflow': '''{
                    "id": "IH Syndication Workflow",
                    "start_window": null,
                    "end_window": null,
                    "window": 1
                }'''
          },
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
    # Return structured Snowflake connection params
    params = {'snowflake_user': env_var['snf_user'],
              'account': env_var['snf_account'],
              'warehouse': warehouse,
              'database': f'{env}_RZ',
              'schema': 'SYNDICATION_IH',
              'snowflake_role': f"svc_{env}_etl_role",
              'env': env_var['env']
              }

    return params


# Starts or resumes a batch based on DAG run configuration
def start_batch(batch_key, **kwargs):
    info = {
        "syndication_workflow": "IH Syndication Workflow"}
    batch_info = kwargs['dag_run'].conf.get(batch_key)
    if batch_info is None:
        batch = new_batch(info.get(batch_key))
        kwargs['ti'].xcom_push(key=info.get(batch_key), value=batch.get('batch_id'))
    else:
        batch_info = json.loads(batch_info)
        batch = new_batch(batch_info.get('id'), batch_info.get('start_window'), batch_info.get('end_window'), batch_info.get('window'))
        kwargs['ti'].xcom_push(key=batch_info.get('id'), value=batch.get('batch_id'))
    kwargs['ti'].xcom_push(key='start_window', value=str(datetime.strptime(str(batch.get('start_timestamp')), '%Y-%m-%d %H:%M:%S').strftime('%Y-%m-%d')))
    kwargs['ti'].xcom_push(key='end_window', value=str(datetime.strptime(str(batch.get('end_timestamp')), '%Y-%m-%d %H:%M:%S').strftime('%Y-%m-%d')))


# Create Glue job tasks dynamically based on table list
table_list_str = Variable.get("syndication_table_list")
table_list = json.loads(table_list_str)
i = table_list
glue_trigger = []
for x in table_list:
    a = GlueJobOperator(
        task_id='syndication_history_properties_'+str(x['tablename']),
        job_name=f"syndication-history-properties-s3-to-snowflake-ingestion-{Variable.get('env')}-invh",
        script_args={
            "--TASK_ID": 'syndication_history_properties_'+str(x['tablename']),
            "--DAG_ID": dag.dag_id,
            "--BATCH_ID": "{{ti.xcom_pull(key='IH Syndication Workflow', task_ids='start_syndication_workflow_properties_batch')}}",
            "--api_feed": x['feed_name']
        },
        dag=dag,
        on_failure_callback=email_alert)
    glue_trigger.append(a)


# Load data into Snowflake from external stage
def load_syndication_data():
    env = Variable.get("env")
    params = get_sf_connection()
    s = snowflake_audit()
    snf_schema = 'SYNDICATION_IH'
    fileformat = 'PIPE_DELIMITED_CSV'
    sf_integration_region = '@' + env + '_RZ.SYNDICATION_IH.STG_SYNDICATION_HISTORY'
    for x in table_list:
        table_name = x['tablename']
        feed_name = x['feed_name']
        try:
            cur = SnowflakeCursor(params)
            s.start_audit(cur, 'SYNDICATION_DATA', snf_schema,
                          dag.dag_id, 'load_syndication_data')
            sql = f"""COPY INTO {env}_RZ.{snf_schema}.{table_name} FROM
                {sf_integration_region}/properties_ih_ils/{feed_name}
                file_format = (format_name = {env}_RZ.{snf_schema}.{fileformat});"""
            cur.execute(sql)
            print('Data loaded to Snowflake')
            res = cur.fetchall()
            logging.info(res)
            s.end_success_audit(res)
            cur.close()
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise err


# Load raw staging data into Snowflake
def load_raw_properties():
    try:
        env = Variable.get("env")
        params = get_sf_connection()
        r_cur = SnowflakeCursor(params)
        r_sql = f"USE {env}_RZ.SYNDICATION_IH;"
        r_cur.execute(r_sql)
        r_sql = """COPY into PROPERTIES_IH_SYN
        from @STG_SYNDICATION_HISTORY/properties_ih_syn/
        FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');"""
        r_cur.execute(r_sql)
        r_cur.close()
    except Exception as err:
        print(err)
        raise err


properties_glue_job = GlueJobOperator(
    task_id='properties_glue_job',
    job_name=f'syndication-history-properties-s3-ingestion-{Variable.get("env")}-invh',
    script_args={
        "--TASK_ID": 'properties_glue_job',
        "--DAG_ID": dag.dag_id,
        "--BATCH_ID": "{{ti.xcom_pull(key='IH Syndication Workflow', task_ids='start_syndication_workflow_properties_batch')}}"
    },
    dag=dag, on_failure_callback=email_alert
)


load_syndication_data = PythonOperator(
    task_id='load_syndication_data',
    python_callable=load_syndication_data,
    provide_context=True,
    dag=dag
)

load_raw_properties = PythonOperator(
    task_id='load_raw_properties',
    python_callable=load_raw_properties,
    provide_context=True,
    dag=dag
)

start_syndication_workflow_properties_batch = PythonOperator(
    task_id='start_syndication_workflow_properties_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'syndication_workflow'},
    provide_context=True,
    dag=dag
)

run_rcz_dbt_task1 = DBTOperator(
    task_id='syndication_rcz_dbt_job1',
    job_name=f"syndication-ih-rcz-job-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:syndication_workflow_ih --vars '{"lpm_batch_id": "'"'"{{ti.xcom_pull(key="IH Syndication Workflow")}}"'"'"}' '''],
    dag=dag
)

run_rcz_dbt_task2 = DBTOperator(
    task_id='syndication_rcz_dbt_job2',
    job_name=f"syndication-ih-job-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:syndication_workflow --vars '{"lpm_batch_id": "{{ ti.xcom_pull(key="IH Syndication Workflow")}}","lpm_report_startdate": "{{ ti.xcom_pull(key="start_window")}}", "lpm_report_enddate": "{{ ti.xcom_pull(key="end_window")}}"}' '''
    ],
    dag=dag
)

run_tz_dbt_task = DBTOperator(
    task_id='syndication_tz_dbt_job',
    job_name=f"syndication-ih-tz-job-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:syndication_workflow_tz --vars '{"lpm_batch_id": "'"'"{{ti.xcom_pull(key="IH Syndication Workflow")}}"'"'"}' ''',
    ],
    dag=dag
)

run_cz_listing_performance = TriggerDagRunOperator(
    task_id='run_cz_listing_performance',
    trigger_dag_id='cz-listing-performance-workflow',
    dag=dag
)

start_syndication_workflow_properties_batch >> properties_glue_job >> glue_trigger >> load_raw_properties >> load_syndication_data >> run_rcz_dbt_task1 >> run_rcz_dbt_task2 >> run_tz_dbt_task >> run_cz_listing_performance
