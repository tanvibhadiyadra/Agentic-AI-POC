from airflow import DAG, settings
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import timedelta, datetime
from custom.common.aws_utility import aws_utility
import pandas as pd
import logging
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import json
from airflow.models import Variable
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization


def snowflake_connection():
    ssm_client = aws_utility.create_client('ssm')
    env = Variable.get("env")
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    private_key_bytes = ssm_params.get('/users/snowflake/account/user/private_key').encode('utf-8')
    private_key_password = ssm_params.get('/users/snowflake/account/user/private_key_password').encode('utf-8')

    p_key = serialization.load_pem_private_key(
        private_key_bytes,
        password=private_key_password,
        backend=default_backend()
    )

    private_key = p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )

    if env.lower() == 'dev':
        snf_schema = 'DEV'
    if env.lower() == 'qa':  # replace with qa values
        snf_schema = 'QA'
    if env.lower() == 'prod':  # replace with prod values
        snf_schema = 'PROD'
    snf_database = 'AUDIT'
    snf_warehouse = 'INVH_ANALYTICS_WAREHOUSE'
    snf_role = 'SYSADMIN'
    # Establish connection to Snowflake
    conn = snowflake.connector.connect(
        user=ssm_params.get('/users/snowflake/account/user'),
        account=ssm_params.get('/users/snowflake/account'),
        warehouse=snf_warehouse,
        database=snf_database,
        schema=snf_schema,
        role=snf_role,
        private_key=private_key
    )
    return conn


def dagrun_history_data_fetch(**kwargs):
    aws_account = Variable.get("ACCOUNT_NAME")

    session = settings.Session()
    dag_id = 'dagrun-metrics'
    conn = snowflake_connection()
    cur = conn.cursor()
    params_info = kwargs['dag_run'].conf.get('dagrun_metrics')
    logging.info(params_info)
    if params_info is None or json.loads(params_info).get('dagrun_timestamp') is None:
        query_to_get_max_date = "SELECT MAX(updated_at) from DAGRUN_HISTORY"
        dagrun_timestamp = cur.execute(query_to_get_max_date).fetchone()[0]
        # dagrun_timestamp = data[0]
        logging.info(dagrun_timestamp)
    else:
        params_info = json.loads(params_info)
        dagrun_timestamp = params_info.get('dagrun_timestamp')
        logging.info(dagrun_timestamp)

    DAG_RUN_SELECT = f'''select dag_id, execution_date execution_date, state as DAG_run_status, run_id, external_trigger, \
     end_date,start_date, run_type, last_scheduling_decision, updated_at\
     from dag_run  where dag_id != '{dag_id}' and cast(updated_at as timestamp) >= '{dagrun_timestamp}' '''

    result = session.execute(DAG_RUN_SELECT)
    # Convert result to DataFrame
    columns = result.keys()
    response_data = pd.DataFrame(result.fetchall(), columns=columns)
    write_pandas(conn, response_data, f'temp_dagrun_history_table_{aws_account}', auto_create_table=True, quote_identifiers=False, overwrite=True)
    merge_query = f"""
        MERGE INTO DAGRUN_HISTORY AS t
        USING temp_dagrun_history_table_{aws_account} AS s
        ON t.run_id = s.run_id and t.dag_id =s.dag_id
        WHEN MATCHED THEN UPDATE SET t.dag_run_status = s.DAG_run_status, t.end_date = s.end_date, t.updated_at=s.updated_at
        WHEN NOT MATCHED THEN INSERT (dag_id, execution_date, DAG_run_status, run_id, external_trigger, end_date, start_date,
        run_type, last_scheduling_decision, updated_at) VALUES (s.dag_id, s.execution_date, s.DAG_run_status, s.run_id, s.external_trigger, s.end_date, s.start_date,
        s.run_type, s.last_scheduling_decision, s.updated_at);
        """
    cur.execute(merge_query)
    conn.commit()
    conn.close()
    session.close()


def dag_data_fetch(**kwargs):
    session = settings.Session()
    aws_account = Variable.get("ACCOUNT_NAME")
    dag_id = 'dagrun-metrics-pipeline'

    DAG_SELECT = f'''select dag_id,description,is_active,is_paused,owners, max_active_runs,schedule_interval,timetable_description,next_dagrun from dag where dag_id != '{dag_id}' '''
    result = session.execute(DAG_SELECT)
    # Convert result to DataFrame
    columns = result.keys()
    response_data = pd.DataFrame(result.fetchall(), columns=columns)
    conn = snowflake_connection()
    write_pandas(conn, response_data, f"DAG_{aws_account}", auto_create_table=True, overwrite=True, quote_identifiers=False)
    conn.commit()
    conn.close()
    session.close()


default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2024, 4, 18),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'dagrun-metrics-pipeline',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 */2 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    params={
        'dagrun_metrics': '''{
            "id": "dagrun-metrics",
            "dagrun_timestamp": null
        }'''})

start = DummyOperator(task_id='start', dag=dag)
end = DummyOperator(task_id='end', dag=dag)

dagrun_history = PythonOperator(
    task_id="dagrun_history",
    python_callable=dagrun_history_data_fetch,
    provide_context=True,
    dag=dag
)

dag_data = PythonOperator(
    task_id="dag_data",
    python_callable=dag_data_fetch,
    provide_context=True,
    dag=dag
)

start >> dagrun_history >> end
start >> dag_data >> end
