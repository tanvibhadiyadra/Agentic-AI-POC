import logging
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta
import tableau_tables
import time
# from custom.common.snowflake_audit import snowflake_audit
# from custom.common.snowflake_utility import *
from custom.common.email_alert import email_alert
from custom.common.aws_utility import aws_utility
from airflow.models import Variable
from custom.common.snowflake_utility import SnowflakeCursor

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2021, 10, 21),
    'provide_context': True,
    'retries': 0,
    'email_on_failure': True
}

dag = DAG(
    'tableau-audit-replication',
    default_args=default_args,
    schedule_interval='@daily',
    max_active_runs=1,
    catchup=False,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


def get_dms_task_info(task_name, dms_client):
    response = dms_client.describe_replication_tasks(
        Filters=[
            {
                'Name': 'replication-task-id',
                'Values': [task_name]
            }
        ])
    return response


def get_dms_endpoint_info(endpoint_id, dms_client):
    response = dms_client.describe_endpoints(
        Filters=[
            {
                'Name': 'endpoint-id',
                'Values': [endpoint_id]
            }
        ])
    return response


def get_dms_instance_info(instance_id, dms_client):
    response = dms_client.describe_replication_instances(
        Filters=[
            {
                'Name': 'replication-instance-id',
                'Values': [instance_id]
            }
        ])
    return response


def get_connection_info(instance_arn, endpoint_arn, dms_client):
    response = dms_client.describe_connections(
        Filters=[
            {
                'Name': 'endpoint-arn',
                'Values': [endpoint_arn]
            },
            {
                'Name': 'replication-instance-arn',
                'Values': [instance_arn]
            }
        ])
    return response


def start_dms_replication_task(dms_arn, dms_client):
    response = dms_client.start_replication_task(
        ReplicationTaskArn=dms_arn,
        StartReplicationTaskType='reload-target'
    )
    return response


def test_connection(endpoint_arn, instance_arn, dms_client):
    response = dms_client.test_connection(
        ReplicationInstanceArn=instance_arn,
        EndpointArn=endpoint_arn
    )
    return response


def get_snowflake_info():
    logging.info('Getting env info')

    # env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    # env_value = env_param.get('Parameter').get('Value')
    ssm_client = aws_utility.create_client('ssm')
    env_value = Variable.get("env")
    logging.info('Getting snowflake variables')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    env_var = {
        'env': env_value,
        'snf_account': ssm_params.get('/users/snowflake/account'),
        'snf_user': ssm_params.get('/users/snowflake/account/user')
    }
    if (env_value == 'qa'):
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
        env_var['database'] = 'QA_AUDIT'
        env_var['schema'] = 'TABLEAU_WORKGROUP'
    elif (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
        env_var['database'] = 'PROD_AUDIT'
        env_var['schema'] = 'TABLEAU_WORKGROUP'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
        env_var['database'] = 'DEV_AUDIT'
        env_var['schema'] = 'TABLEAU_WORKGROUP'
    env_var['role'] = f"svc_{env_value}_etl_role"
    return env_var


def start_dms(ti):
    replication_task_name = 'tableau-audit-migration'
    tableau_endpoint_id = 'tableau-postgres'
    s3_endpoint_id = 's3-tableau-audit'
    dms_instance_id = 'dna-tableau-audit-replication-instance'

    # client = boto3.client('dms', region_name='us-east-1')
    client = aws_utility.create_client('dms')

    tableau_endpoint_info = get_dms_endpoint_info(tableau_endpoint_id, client)
    tableau_endpoint_arn = tableau_endpoint_info['Endpoints'][0]['EndpointArn']

    s3_endpoint_info = get_dms_endpoint_info(s3_endpoint_id, client)
    s3_endpoint_arn = s3_endpoint_info['Endpoints'][0]['EndpointArn']

    dms_instance_info = get_dms_instance_info(dms_instance_id, client)
    dms_instance_arn = (dms_instance_info['ReplicationInstances'][0]
                        ['ReplicationInstanceArn'])
    tableau_dms_info = get_dms_task_info(replication_task_name, client)
    tableau_dms_arn = (tableau_dms_info['ReplicationTasks'][0]
                       ['ReplicationTaskArn'])
    tableau_dms_status = tableau_dms_info['ReplicationTasks'][0]['Status']

    if (tableau_dms_status == 'running'):
        logging.error('Tableau audit dms replication task is already running.')
        logging.info(tableau_dms_info)
        exit(1)

    logging.info('Testing tableau postgres db connection')
    test_tableau_connection_info = test_connection(
        tableau_endpoint_arn, dms_instance_arn, client)
    tableau_connection_status = (test_tableau_connection_info['Connection']
                                 ['Status'])
    while (tableau_connection_status == 'testing'):
        time.sleep(5)
        tableau_connection_info = get_connection_info(
            dms_instance_arn, tableau_endpoint_arn, client)
        tableau_connection_status = (tableau_connection_info['Connections'][0]
                                     ['Status'])
        if (tableau_connection_status == 'failed'):
            failure_reason = (tableau_connection_info['Connections'][0]
                              ['LastFailureMessage'])
            logging.error(
                'Connection to Tableau Postgres failed due to {}'.
                format(failure_reason))
            exit(1)

    logging.info('Testing tableau S3 bucket connection')
    test_s3_connection_info = test_connection(
        s3_endpoint_arn, dms_instance_arn, client)
    s3_connection_status = test_s3_connection_info['Connection']['Status']
    while (s3_connection_status == 'testing'):
        time.sleep(5)
        s3_connection_info = get_connection_info(
            dms_instance_arn, s3_endpoint_arn, client)
        s3_connection_status = s3_connection_info['Connections'][0]['Status']
        if (s3_connection_status == 'failed'):
            failure_reason = (s3_connection_info['Connections'][0]
                              ['LastFailureMessage'])
            logging.error(
                'Connection to Tableau S3 bucket failed due to {}'
                .format(failure_reason))
            exit(1)

    logging.info('Starting tableau audit dms replication task')
    dms_response = start_dms_replication_task(tableau_dms_arn, client)
    status = dms_response['ReplicationTask']['Status']
    while (status not in ['stopped', 'failed']):
        time.sleep(20)
        tableau_dms_info = get_dms_task_info(replication_task_name, client)
        status = tableau_dms_info['ReplicationTasks'][0]['Status']
        if (status == 'failed'):
            failure_reason = (tableau_dms_info['ReplicationTasks'][0]
                              ['StopReason'])
            logging.error(
                'Tableau audit replication task failed, due to: {}'.
                format(failure_reason))
            exit(1)
        elif (status == 'stopped'):
            stop_reason = tableau_dms_info['ReplicationTasks'][0]['StopReason']
            if (stop_reason != 'Stop Reason FULL_LOAD_ONLY_FINISHED'):
                logging.error(
                    'Tableau audit replication task stopped, due to: {}'.
                    format(stop_reason))
                exit(1)
    logging.info('Tableau audit DMS replication task complete')


def copy_data(ti):
    logging.info('Starting copy from S3 to snowflake')
    # client = boto3.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info()
    params = {
        'snowflake_user': sf_secret['snf_user'],
        'account': sf_secret['snf_account'],
        'warehouse': sf_secret['warehouse'],
        'database': sf_secret['database'],
        'schema': sf_secret['schema'],
        'snowflake_role': sf_secret['role']
    }

    tables = tableau_tables.table_list
    for table in tables:
        logging.info('Loading {} table'.format(table))
        truncate_query = 'TRUNCATE TABLE {}.{}.{};'.format(
            sf_secret['database'], sf_secret['schema'], table)

        copy_query = ('COPY INTO {}.{}.{} FROM '
                      '@{}.{}.STG_TABLEAU_DNA/public/'
                      '{}/ FILE_FORMAT = ( FORMAT_NAME = {}'
                      '.{}.PIPE_DELIMITED_ENCLOSED_DQ);'.format(
                          sf_secret['database'],
                          sf_secret['schema'],
                          table,
                          sf_secret['database'],
                          sf_secret['schema'],
                          table,
                          sf_secret['database'], sf_secret['schema']))

        cursor = SnowflakeCursor(params)
        logging.info(truncate_query)
        cursor.execute(truncate_query)
        logging.info(copy_query)
        cursor.execute(copy_query)
        logging.info('Load complete for {} table'.format(table))
        cursor.close


def historical_load_data(ti):
    logging.info('Starting historical load')
    # client = boto3.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info()
    params = {
        'snowflake_user': sf_secret['snf_user'],
        'account': sf_secret['snf_account'],
        'warehouse': sf_secret['warehouse'],
        'database': sf_secret['database'],
        'schema': sf_secret['schema'],
        'snowflake_role': sf_secret['role']
    }
    tables = tableau_tables.table_list
    for table in tables:
        logging.info('Loading historical data for {} table'.format(table))
        insert_query = ('INSERT INTO {}.{}.HISTORICAL_{}'
                        ' SELECT *, CURRENT_TIMESTAMP() FROM {};'
                        .format(sf_secret['database'],
                                sf_secret['schema'],
                                table, table))

        cursor = SnowflakeCursor(params)
        logging.info(insert_query)
        cursor.execute(insert_query)
        logging.info('Load complete for {} table'.format(table))
        cursor.close


start_dms_task = PythonOperator(
    task_id='start_dms',
    python_callable=start_dms,
    provide_context=True,
    dag=dag
)

copy_task = PythonOperator(
    task_id='copy_data',
    python_callable=copy_data,
    provide_context=True,
    dag=dag
)


historical_load_task = PythonOperator(
    task_id='historical_load_data',
    python_callable=historical_load_data,
    provide_context=True,
    dag=dag
)


trigger_historical_dag = TriggerDagRunOperator(
    task_id='trigger_workgroup_historical_data',
    trigger_dag_id='tableau-workgroup-historical',  # DAG to trigger
    wait_for_completion=False,
    dag=dag
)


start_dms_task >> copy_task >> [historical_load_task, trigger_historical_dag]
