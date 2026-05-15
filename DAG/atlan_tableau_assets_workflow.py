from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.models import Variable
from datetime import datetime, timedelta
from custom.common.batch import new_batch
from custom.common.aws_utility import aws_utility
from custom.common.email_alert import email_alert, email_on_success
from custom.operator.dbt.DBTOperator import DBTOperator
import pytz
import pendulum
from custom.common.snowflake_utility import SnowflakeCursor

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2024, 8, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'atlan-tableau-assets-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 6 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=200),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)

env = Variable.get("env")
atlan_tableau_connection_qualified_name = Variable.get("atlan_tableau_connection_qualified_name")


def get_snf_conn():
    ssm_client = aws_utility.create_client('ssm')
    snf_role = f"svc_{env}_etl_role"
    snf_db = f'{env}_RZ'
    snf_schema = 'Atlan'
    if (env == 'prod'):
        warehouse = 'SVC_PROD_ETL_XS_WAREHOUSE'
    else:
        warehouse = 'SVC_ETL_XS_WAREHOUSE'

    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': warehouse,
              'database': snf_db,
              'schema': snf_schema,
              'snowflake_role': snf_role
              }
    cursor = SnowflakeCursor(params)
    return cursor


def start_batch(**kwargs):
    start_time = datetime.now(pytz.timezone('America/Los_Angeles'))
    end_time = start_time - timedelta(days=1)
    batch = new_batch('Atlan Tableau Assets', start_time, end_time, 1)
    kwargs['ti'].xcom_push(key='Atlan Tableau Assets', value=batch.get('batch_id'))


# def load_atlan_tableau_assets():
#     l_cur = get_snf_conn()
#     atlan_sql = f"USE {env}_RZ.ATLAN;"
#     l_cur.execute(atlan_sql)
#     atlan_sql = """COPY into Tableau_Assets
#     from @STG_ATLAN/tableau_assets/
#     FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');"""
#     l_cur.execute(atlan_sql)
#     l_cur.close()

def load_atlan_tableau_assets():
    l_cur = get_snf_conn()
    l_cur.execute(f"USE {env}_RZ.ATLAN;")

    # Get today's date in YYYY-MM-DD format
    today = datetime.today().strftime("%Y-%m-%d")

    atlan_sql = f"""
        COPY INTO Tableau_Assets
        FROM @STG_ATLAN/tableau_assets/run_date={today}/
        FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');
    """

    print(f"Loading partition: run_date={today}")

    l_cur.execute(atlan_sql)
    l_cur.close()


start_atlan_tableau_assets_batch = PythonOperator(
    task_id='start_atlan_tableau_assets_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'atlan tableau assets'},
    provide_context=True,
    dag=dag,
)


atlan_twb_assets_glue_job = GlueJobOperator(
    task_id='atlan_twb_assets_glue_job',
    job_name=f'atlan-tableau-assets-ingestion-{env}-invh',
    script_args={
        "--TASK_ID": 'atlan_twb_assets_glue_job',
        "--DAG_ID": dag.dag_id,
        "--BATCH_ID": "{{ti.xcom_pull(key='Atlan Tableau Assets', task_ids='start_atlan_tableau_assets_batch')}}",
        "--ASSET_TYPE": "TableauWorkbook",
        "--CONNECTION_QUALIFIED_NAME": atlan_tableau_connection_qualified_name
    },
    dag=dag
)

atlan_tds_assets_glue_job = GlueJobOperator(
    task_id='atlan_tds_assets_glue_job',
    job_name=f'atlan-tableau-assets-ingestion-{env}-invh',
    script_args={
        "--TASK_ID": 'atlan_tds_assets_glue_job',
        "--DAG_ID": dag.dag_id,
        "--BATCH_ID": "{{ti.xcom_pull(key='Atlan Tableau Assets', task_ids='start_atlan_tableau_assets_batch')}}",
        "--ASSET_TYPE": "TableauPublishedDatasource",
        "--CONNECTION_QUALIFIED_NAME": atlan_tableau_connection_qualified_name
    },
    dag=dag
)

load_atlan_tableau_assets = PythonOperator(
    task_id='load_atlan_tableau_assets',
    python_callable=load_atlan_tableau_assets,
    provide_context=True,
    dag=dag
)

dbt_atlan_metadata = DBTOperator(
    task_id='dbt_atlan_metadata',
    job_name=f'atlan-tableau-assets-{env}',
    steps_override=[
        '''dbt run --select atlan_metadata --vars '{"atlan_tableau_batch_id": "{{ti.xcom_pull(key=\'Atlan Tableau Assets\', task_ids=\'start_atlan_tableau_assets_batch\')}}"}' '''
    ],
    dag=dag,
    timeout=5400,
    check_interval=120
)

start_atlan_tableau_assets_batch >> [atlan_twb_assets_glue_job, atlan_tds_assets_glue_job] >> load_atlan_tableau_assets >> dbt_atlan_metadata
