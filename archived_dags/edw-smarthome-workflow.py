import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime, timedelta
import time
from custom.common.DMS_Audit import DMS_AUDIT

ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env_value = env_param.get('Parameter').get('Value')
schedule = ''

if(env_value == 'prod'):
    schedule = '33 14 * * *'
else:
    schedule = '50 15 * * *'

default_args = {
'owner': 'airflow',
'start_date': datetime(2021, 12, 14),
'provide_context': True,
'retries': 0,
'email': 'rohan.singh@invitationhomes.com',
'email_on_failure': True
}

dag = DAG(
    dag_id = 'edw-smarthome-workflow',
    schedule_interval=schedule,
    default_args=default_args,
    max_active_runs=1,
	catchup=False
)
#Returns information about replication tasks for your account in the current region.
def get_dms_task_info(task_name, dms_client):
    response = dms_client.describe_replication_tasks(
        Filters=[
            {
                'Name': 'replication-task-id',
                'Values': [task_name]
            }
        ])
    return response
#Returns information about the endpoints for your account in the current region.    
def get_dms_endpoint_info(endpoint_id, dms_client):
    response = dms_client.describe_endpoints(
        Filters=[
            {
                'Name': 'endpoint-id',
                'Values': [endpoint_id]
            }
        ])
    return response
#Returns information about replication instances for your account in the current region.
def get_dms_instance_info(instance_id, dms_client):
    response = dms_client.describe_replication_instances(
        Filters=[
            {
                'Name': 'replication-instance-id',
                'Values': [instance_id]
            }
        ])
    return response
#Describes the status of the connections that have been made between the replication instance and an endpoint. Connections are created when you test an endpoint.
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
#Starts the replication task.
def start_dms_replication_task(dms_arn, dms_client):
    response = dms_client.start_replication_task(
        ReplicationTaskArn=dms_arn,
        StartReplicationTaskType='reload-target'
    )
    return response
#Tests the connection between the replication instance and the endpoint.    
def test_connection(endpoint_arn, instance_arn, dms_client):
    response = dms_client.test_connection(
        ReplicationInstanceArn=instance_arn,
        EndpointArn=endpoint_arn
    )
    return response

def start_dms(replication_task_name, source_endpoint_id, target_endpoint_id, dms_instance_id):
    client = boto3.client('dms', region_name='us-east-1')

    dms_info = get_dms_task_info(replication_task_name, client)
    dms_arn = dms_info['ReplicationTasks'][0]['ReplicationTaskArn']
    dms_status = dms_info['ReplicationTasks'][0]['Status']
    #If the The Task is already Running
    if(dms_status == 'running'):
        logging.error('DMS task is already running.')
        logging.info(dms_info)
        exit(1)
    #Fetching DMS Replication Tasks Response
    logging.info(f'Starting {replication_task_name} dms replication task')
    dms_response = start_dms_replication_task(dms_arn, client)
    status = dms_response['ReplicationTask']['Status']
    while(status not in ['stopped', 'failed']):
        time.sleep(20)
        dms_info = get_dms_task_info(replication_task_name, client)
        status = dms_info['ReplicationTasks'][0]['Status']
        # success_flag=1 is Success and assinging no reason
        reason=''
        success_flag=1
        # In Failed or Stopped Case We set success_flag as '0' and append the Reason
        if (status == 'failed'):
            failure_reason = dms_info['ReplicationTasks'][0]['StopReason']
            reason = failure_reason
            success_flag = 0
            # Audit When the Task Failed
            DMS_AUDIT.dms_audit(dms_arn,client,success_flag,reason,replication_task_name,dag.dag_id)
            logging.error(f'{replication_task_name} dms replication task failed, due to: {failure_reason}')
            exit(1)
        elif (status == 'stopped'):
            try:
                stop_reason = dms_info['ReplicationTasks'][0]['StopReason']
                reason = stop_reason
                if(stop_reason != 'Stop Reason FULL_LOAD_ONLY_FINISHED'):   
                    success_flag = 0
                    # Audit When the Task Stopped without any Manual Intervention
                    DMS_AUDIT.dms_audit(dms_arn,client,success_flag,reason,replication_task_name,dag.dag_id)
                    logging.error(f'{replication_task_name} dms replication task stopped, due to: {stop_reason}')
                    exit(1)
            except:
                reason = 'Stop Reason Not Found'
                success_flag = 0
                # Audit When the Task got Manually Interventioned to Stop or if there is 'No Reason' to stop
                DMS_AUDIT.dms_audit(dms_arn,client,success_flag,reason,replication_task_name,dag.dag_id)
                logging.error(f'{replication_task_name} dms replication task stopped, due to: {stop_reason}')
                exit(1)
    # Audit When the Task is under Still 'Running'   
    DMS_AUDIT.dms_audit(dms_arn,client,success_flag,reason,replication_task_name,dag.dag_id)
    logging.info(f'{replication_task_name} dms replication task complete')

def start_dms_dim():
    replication_task_name = 'edw-dms-task-dim'
    source_endpoint_id = 'sql-server'
    target_endpoint_id = 'dms-s3-endpoint-dim'
    dms_instance_id = 'dna-replication-instance'
    start_dms(replication_task_name, source_endpoint_id, target_endpoint_id, dms_instance_id)

def start_dms_fact():
    replication_task_name = 'edw-dms-task-fact'
    source_endpoint_id = 'sql-server'
    target_endpoint_id = 'dms-s3-endpoint-fact'
    dms_instance_id = 'dna-replication-instance'
    start_dms(replication_task_name, source_endpoint_id, target_endpoint_id, dms_instance_id)

def start_dms_incremental():
    replication_task_name = 'edw-dms-task-incremental-snapshot'
    source_endpoint_id = 'sql-server'
    target_endpoint_id = 'dms-s3-endpoint-fact'
    dms_instance_id = 'dna-replication-instance'
    start_dms(replication_task_name, source_endpoint_id, target_endpoint_id, dms_instance_id)

start_smarthome_load = DummyOperator(
    task_id='start_smarthome_load',
    dag=dag
)

dms_edw_dim = PythonOperator(
    task_id='dms_edw_dim',
    python_callable=start_dms_dim,
    provide_context=True,
    dag=dag
)

dms_edw_fact = PythonOperator(
    task_id='dms_edw_fact',
    python_callable=start_dms_fact,
    provide_context=True,
    dag=dag
)

dms_edw_incremental = PythonOperator(
    task_id='dms_edw_incremental',
    python_callable=start_dms_incremental,
    provide_context=True,
    dag=dag
)

end_smarthome_load = DummyOperator(
    task_id='end_smarthome_load',
    dag=dag
)
    
start_smarthome_load >> [dms_edw_dim, dms_edw_fact, dms_edw_incremental]
[dms_edw_dim, dms_edw_fact, dms_edw_incremental] >> end_smarthome_load
