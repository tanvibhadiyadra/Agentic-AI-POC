from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.models import Variable
import json
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.batch import new_batch
from custom.common.aws_utility import aws_utility
from custom.common.email_alert import email_alert
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2023, 8, 1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'chatmeter-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 6 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    on_failure_callback=email_alert,
    params={
        'reviews': '''{
            "id": "Chatmeter Market Review",
            "start_window": null,
            "end_window": null,
            "window": 1
        }''',
        'listings': '''{
            "id": "Chatmeter Market Listings",
            "start_window": null,
            "end_window": null,
            "window": 1
        }''',
        'reviews_deleted': '''{
            "id": "Chatmeter Market Reviews deleted",
            "start_window": null,
            "end_window": null,
            "window": 1
        }'''
    },
)


env = Variable.get("env")
if env.lower() == 'dev':
    snf_role = 'SVC_DEV_ETL_ROLE'
    snf_warehouse = 'SVC_ETL_S_WAREHOUSE'
elif env.lower() == 'qa':
    snf_role = 'SVC_QA_ETL_ROLE'
    snf_warehouse = 'SVC_ETL_S_WAREHOUSE'
elif env.lower() == 'prod':
    snf_role = 'SVC_PROD_ETL_ROLE'
    snf_warehouse = 'SVC_PROD_ETL_S_WAREHOUSE'
snf_db = f'{env}_RZ'
snf_schema = 'CHATMETER'


def start_batch(batch_key, **kwargs):
    info = {
        "reviews": "Chatmeter Market Review",
        "listings": "Chatmeter Market Listings",
        "reviews_deleted": "Chatmeter Market Reviews deleted"}
    batch_info = kwargs['dag_run'].conf.get(batch_key)
    if batch_info is None:
        batch = new_batch(info.get(batch_key))
        kwargs['ti'].xcom_push(key=info.get(batch_key), value=batch.get('batch_id'))
    else:
        batch_info = json.loads(batch_info)
        batch = new_batch(batch_info.get('id'), batch_info.get('start_window'), batch_info.get('end_window'), batch_info.get('window'))
        kwargs['ti'].xcom_push(key=batch_info.get('id'), value=batch.get('batch_id'))
    kwargs['ti'].xcom_push(key='start_window', value=str(batch.get('start_timestamp')))
    kwargs['ti'].xcom_push(key='end_window', value=str(batch.get('end_timestamp')))


def gen_dbt_cmd(**kwargs):
    r_batch_id = kwargs['ti'].xcom_pull(key="Chatmeter Market Review", task_ids="start_public_review_batch")
    l_batch_id = kwargs['ti'].xcom_pull(key="Chatmeter Market Listings", task_ids="start_listings_batch")
    rd_batch_id = kwargs['ti'].xcom_pull(key="Chatmeter Market Reviews deleted", task_ids="start_reviews_deleted_batch")
    dbt_cmd = 'dbt run --select tag:chatmeter --vars "{review_batch_id: ' + r_batch_id + ', listing_batch_id: ' + l_batch_id + ', review_deleted_batch_id: ' + rd_batch_id + '}"'
    kwargs['ti'].xcom_push(key='dbt_cmd', value=dbt_cmd)


def get_snowflake_cursor():
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': snf_warehouse,
              'database': snf_db,
              'schema': snf_schema,
              'snowflake_role': snf_role
              }
    return SnowflakeCursor(params)


def load_raw_listings():
    s = snowflake_audit()
    l_cur = get_snowflake_cursor()
    s.start_audit(l_cur, "BUSINESS_MARKET_LISTINGS", "CHATMETER", "chatmeter-workflow", "load_raw_listings")
    listings_sql = f"USE {env}_RZ.CHATMETER;"
    l_cur.execute(listings_sql)
    listings_sql = """COPY into BUSINESS_MARKET_LISTINGS
    from @STG_CHATMETER/listings/
    FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');"""
    l_cur.execute(listings_sql)
    res = l_cur.fetchall()
    s.end_success_audit(res)
    l_cur.close()


def load_raw_reviews():
    s = snowflake_audit()
    r_cur = get_snowflake_cursor()
    s.start_audit(r_cur, "BUSINESS_MARKET_REVIEWS", "CHATMETER", "chatmeter-workflow", "load_raw_reviews")
    r_sql = f"USE {env}_RZ.CHATMETER;"
    r_cur.execute(r_sql)
    r_sql = """COPY into BUSINESS_MARKET_REVIEWS
    from @STG_CHATMETER/reviews/
    FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');"""
    r_cur.execute(r_sql)
    res = r_cur.fetchall()
    s.end_success_audit(res)
    r_cur.close()


def load_deleted_reviews():
    s = snowflake_audit()
    r_cur = get_snowflake_cursor()
    s.start_audit(r_cur, "BUSINESS_MARKET_REVIEWS_DELETED", "CHATMETER", "chatmeter-workflow", "load_deleted_reviews")
    r_sql = f"USE {env}_RZ.CHATMETER;"
    r_cur.execute(r_sql)
    r_sql = """COPY into BUSINESS_MARKET_REVIEWS_DELETED
    from @STG_CHATMETER/deleted_reviews/
    FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');"""
    r_cur.execute(r_sql)
    res = r_cur.fetchall()
    s.end_success_audit(res)
    r_cur.close()


start_public_review_batch = PythonOperator(
    task_id='start_public_review_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'reviews'},
    provide_context=True,
    dag=dag
)

start_reviews_deleted_batch = PythonOperator(
    task_id='start_reviews_deleted_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'reviews_deleted'},
    provide_context=True,
    dag=dag
)

public_review_glue_job = GlueJobOperator(
    task_id='public_review_glue_job',
    job_name=f'chatmeter-market-reviews-s3-ingestion-{env}-invh',
    script_args={
        "--TASK_ID": 'public_review_glue_job',
        "--DAG_ID": dag.dag_id,
        "--lastUpdatedAfter": "{{ti.xcom_pull(key='start_window', task_ids='start_public_review_batch')}}",
        "--BATCH_ID": "{{ti.xcom_pull(key='Chatmeter Market Review', task_ids='start_public_review_batch')}}"
    },
    dag=dag
)

public_deleted_review_glue_job = GlueJobOperator(
    task_id='public_deleted_review_glue_job',
    job_name=f'chatmeter-market-deleted-reviews-s3-ingestion-{env}-invh',
    script_args={
        "--TASK_ID": 'public_deleted_review_glue_job',
        "--DAG_ID": dag.dag_id,
        "--sinceDate": "{{ti.xcom_pull(key='start_window', task_ids='start_reviews_deleted_batch')}}",
        "--BATCH_ID": "{{ti.xcom_pull(key='Chatmeter Market Reviews deleted', task_ids='start_reviews_deleted_batch')}}"
    },
    dag=dag
)


load_raw_listings = PythonOperator(
    task_id='load_raw_listings',
    python_callable=load_raw_listings,
    provide_context=True,
    dag=dag
)


start_listings_batch = PythonOperator(
    task_id='start_listings_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'listings'},
    provide_context=True,
    dag=dag
)


listings_glue_job = GlueJobOperator(
    task_id='listings_glue_job',
    job_name=f'chatmeter-market-listings-s3-ingestion-{env}-invh',
    script_args={
        "--TASK_ID": 'listings_glue_job',
        "--DAG_ID": dag.dag_id,
        "--lastUpdatedAfter": "{{ti.xcom_pull(key='start_window', task_ids='start_listings_batch')}}",
        "--BATCH_ID": "{{ti.xcom_pull(key='Chatmeter Market Listings', task_ids='start_listings_batch')}}"
    },
    dag=dag
)


load_raw_reviews = PythonOperator(
    task_id='load_raw_reviews',
    python_callable=load_raw_reviews,
    provide_context=True,
    dag=dag
)

load_deleted_reviews = PythonOperator(
    task_id='load_deleted_reviews',
    python_callable=load_deleted_reviews,
    provide_context=True,
    dag=dag
)

gen_dbt_cmd = PythonOperator(
    task_id='gen_dbt_cmd',
    python_callable=gen_dbt_cmd,
    provide_context=True,
    dag=dag
)

run_dbt_task = DBTOperator(task_id='les_dbt_job',
                           job_name=f'les-job-{env}',
                           timeout=1200, check_interval=120,
                           steps_override=["{{ti.xcom_pull(key='dbt_cmd', task_ids='gen_dbt_cmd')}}", ],
                           dag=dag)

run_cz_chatmeter_workflow = TriggerDagRunOperator(
    task_id="cz_chatmeter_workflow",
    trigger_dag_id="cz-chatmeter-workflow",
    conf={
        "review_batch_id": "{{ti.xcom_pull(key='Chatmeter Market Review', task_ids='start_public_review_batch')}}",
        "listing_batch_id": "{{ti.xcom_pull(key='Chatmeter Market Listings', task_ids='start_listings_batch')}}"
    },
    dag=dag,
)

start_public_review_batch >> public_review_glue_job >> load_raw_reviews
start_listings_batch >> listings_glue_job >> load_raw_listings
start_reviews_deleted_batch >> public_deleted_review_glue_job >> load_deleted_reviews
[load_raw_listings, load_raw_reviews, load_deleted_reviews] >> gen_dbt_cmd
gen_dbt_cmd >> run_dbt_task >> run_cz_chatmeter_workflow
