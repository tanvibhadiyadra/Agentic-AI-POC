from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.exceptions import AirflowFailException
from custom.common.email_alert import email_alert
from datetime import datetime
import boto3
from custom.common.snowflake_data_ingestion_module import snowflake_ingestion
import logging


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 3, 3),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'snowflake-data-ingestion',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=11,
    schedule_interval=None,
    on_failure_callback=email_alert,
    params={"source": "DATABASE.SCHEMA.TABLENAME",
            "target": "DATABASE.SCHEMA.TABLENAME"}
)


def data_ingestion_snowflake(**context):
    try:
        ssm_client = boto3.client('ssm', region_name='us-east-1')

        env_value = ssm_client.get_parameter(Name='env', WithDecryption=True)['Parameter']['Value']

        if env_value == 'dev':
            envf_value = 'DEV'
        elif env_value == 'qa':
            envf_value = 'QA'
        elif env_value == 'prod':
            envf_value = 'PROD'

        print(envf_value)

        # ex: source = DATABASE.SCHEMA.TABLENAME
        source = context['dag_run'].conf["source"]
        target = context['dag_run'].conf["target"]

        target_db = target.split(".")[0]
        logging.info('target_database: %s', target_db)
        target_schema = target.split(".")[1]
        logging.info('target_schema: %s', target_schema)
        target_table = target.split(".")[2]
        logging.info('target_table: %s', target_table)

        if source == "DATABASE.SCHEMA.TABLENAME" or target == "DATABASE.SCHEMA.TABLENAME":
            raise AirflowFailException(
                'Failed: Please pass correct arguments')
        else:
            if envf_value in target_db.split("_"):

                sql_query = f'INSERT INTO {target} SELECT * FROM {source}'
                logging.info('sql_query: %s', sql_query)

                snowflake_ingestion(
                    dag.dag_id, 'data_ingestion_snowflake', sql_query, 'SYSADMIN',
                    'INVH_EDW_SNOWFLAKE', target_db, target_schema, target_table)
            else:
                raise AirflowFailException(
                    'Failed: Cannot ingest the data to ' + target +
                    ' from the current environment ' + env_value)

    except Exception as err:
        logging.error('Error: %s', err)
        raise err


data_ingestion_snowflake = PythonOperator(
    task_id='data_ingestion_snowflake_pipeline',
    python_callable=data_ingestion_snowflake,
    provide_context=True,
    dag=dag,
)


start_dag = DummyOperator(task_id='start_dag', dag=dag)
end_dag = DummyOperator(task_id='end_dag', dag=dag)


start_dag >> data_ingestion_snowflake >> end_dag
