import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import time
from custom.common.DMS_Audit import DMS_AUDIT
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.models import Variable
import pendulum

# Scheduler
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env_value = env_param.get('Parameter').get('Value')
schedule = ''

if (env_value == 'prod'):
    schedule = '33 08 * * *'
else:
    schedule = '03 11 * * *'

default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2021, 12, 22, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'edw-daily-replication',
    schedule_interval=schedule,
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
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


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    logging.info('Getting snowflake variables')
    parameter = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env = parameter.get("Parameter").get("Value")
    parameter = ssm_client.get_parameter(
        Name='/users/snowflake/account', WithDecryption=True)
    account = parameter.get("Parameter").get("Value")
    parameter = ssm_client.get_parameter(
        Name='/users/snowflake/account/user', WithDecryption=True)
    user = parameter.get("Parameter").get("Value")
    parameter = ssm_client.get_parameter(
        Name='/users/snowflake/account/password', WithDecryption=True)
    password = parameter.get("Parameter").get("Value")
    env_var = {'env': env, 'snf_account': account,
               'snf_user': user, 'snf_key': password}
    if env.lower() == 'dev':
        env_var['snf_warehouse'] = 'INVH_EDW_SNOWFLAKE'
        env_var['snf_raw_db'] = 'DEV_RZ'
        env_var['snf_database'] = 'DEV_TZ'
        env_var['snf_schema'] = 'EDW_DBO_REPLICA'
        env_var['snf_stg_sch'] = 'STG_EDW'
        env_var['snf_role'] = 'accountadmin'
    if env.lower() == 'qa':  # replace with qa values
        env_var['snf_warehouse'] = 'INVH_EDW_SNOWFLAKE'
        env_var['snf_raw_db'] = 'QA_RZ'
        env_var['snf_database'] = 'QA_TZ'
        env_var['snf_schema'] = 'EDW_DBO_REPLICA'
        env_var['snf_stg_sch'] = 'STG_EDW'
        env_var['snf_role'] = 'accountadmin'
    if env.lower() == 'prod':  # replace with prod values
        env_var['snf_warehouse'] = 'INVH_EDW_SNOWFLAKE'
        env_var['snf_raw_db'] = 'PROD_RZ'
        env_var['snf_database'] = 'PROD_TZ'
        env_var['snf_schema'] = 'EDW_DBO_REPLICA'
        env_var['snf_stg_sch'] = 'STG_EDW'
        env_var['snf_role'] = 'accountadmin'
    return env_var


def start_dms(ti):
    replication_task_name = 'edw-replication-task'
    sqlserver_endpoint_id = 'sql-server'
    s3_endpoint_id = 'edw-dms-s3-target'
    dms_instance_id = 'dna-replication-instance'

    client = boto3.client('dms', region_name='us-east-1')

    sqlserver_endpoint_info = get_dms_endpoint_info(
        sqlserver_endpoint_id, client)
    sqlserver_endpoint_arn = sqlserver_endpoint_info['Endpoints'][0][
        'EndpointArn']
    s3_endpoint_info = get_dms_endpoint_info(s3_endpoint_id, client)
    s3_endpoint_arn = s3_endpoint_info['Endpoints'][0]['EndpointArn']
    dms_instance_info = get_dms_instance_info(dms_instance_id, client)
    dms_instance_arn = dms_instance_info['ReplicationInstances'][0][
        'ReplicationInstanceArn']
    dms_info = get_dms_task_info(replication_task_name, client)
    dms_arn = dms_info['ReplicationTasks'][0]['ReplicationTaskArn']
    dms_status = dms_info['ReplicationTasks'][0]['Status']
    if (dms_status == 'running'):
        logging.error('dms replication task is already running.')
        logging.info(dms_info)
        exit(1)
    logging.info('db connection')
    test_sql_connection_info = test_connection(
        sqlserver_endpoint_arn, dms_instance_arn, client)
    sql_connection_status = test_sql_connection_info['Connection']['Status']
    reason = ''
    success_flag = 1
    while (sql_connection_status == 'testing'):
        time.sleep(5)
        sql_connection_info = get_connection_info(
            dms_instance_arn, sqlserver_endpoint_arn, client)
        sql_connection_status = sql_connection_info['Connections'][0]['Status']
        if (sql_connection_status == 'failed'):
            failure_reason = sql_connection_info['Connections'][0][
                'LastFailureMessage']
            logging.error('Connection failed due to {}'.format(failure_reason))
            exit(1)
    logging.info('Testing S3 bucket connection')
    test_s3_connection_info = test_connection(
        s3_endpoint_arn, dms_instance_arn, client)
    s3_connection_status = test_s3_connection_info['Connection']['Status']
    while (s3_connection_status == 'testing'):
        time.sleep(5)
        s3_connection_info = get_connection_info(
            dms_instance_arn, s3_endpoint_arn, client)
        s3_connection_status = s3_connection_info['Connections'][0]['Status']
        if (s3_connection_status == 'failed'):
            failure_reason = s3_connection_info['Connections'][0][
                'LastFailureMessage']
            logging.error(
                'Connection to S3 bucket failed due to {}'.format(
                    failure_reason))
            exit(1)
    logging.info('Starting dms replication task')
    dms_response = start_dms_replication_task(dms_arn, client)
    status = dms_response['ReplicationTask']['Status']
    while (status not in ['stopped', 'failed']):
        time.sleep(20)
        dms_info = get_dms_task_info(replication_task_name, client)
        status = dms_info['ReplicationTasks'][0]['Status']
        startdate = dms_info['ReplicationTasks'][0]['ReplicationTaskStats'][
            'StartDate']
        stopdate = dms_info['ReplicationTasks'][0]['ReplicationTaskStats'][
            'StopDate']
        if (status == 'failed'):
            failure_reason = dms_info['ReplicationTasks'][0]['StopReason']
            success_flag = 0
            reason = failure_reason
            DMS_AUDIT.dms_audit(
                dms_arn, client, success_flag, reason, replication_task_name,
                dag.dag_id, startdate, stopdate)
            logging.error(
                'replication task failed, due to: {}'.format(failure_reason))
            exit(1)
        elif (status == 'stopped'):
            try:
                stop_reason = dms_info['ReplicationTasks'][0]['StopReason']
                startdate = dms_info['ReplicationTasks'][0][
                    'ReplicationTaskStats']['StartDate']
                stopdate = dms_info['ReplicationTasks'][0][
                    'ReplicationTaskStats']['StopDate']
                if (stop_reason != 'Stop Reason FULL_LOAD_ONLY_FINISHED'):
                    success_flag = 0
                    reason = stop_reason
                    DMS_AUDIT.dms_audit(
                        dms_arn, client, success_flag, reason,
                        replication_task_name, dag.dag_id, startdate, stopdate)
                    logging.error(
                        'replication task stopped, due to: {}'.format(
                            stop_reason))
                    exit(1)
            except Exception as e:
                dms_info = get_dms_task_info(replication_task_name, client)
                startdate = dms_info['ReplicationTasks'][0][
                    'ReplicationTaskStats']['StartDate']
                stopdate = dms_info['ReplicationTasks'][0][
                    'ReplicationTaskStats']['StopDate']
                reason = 'Stop Reason Not Found'
                success_flag = 0
                # Audit When the Task got Manually Interventioned to Stop or
                # if there is 'No Reason' to stop the load
                DMS_AUDIT.dms_audit(
                    dms_arn, client, success_flag, reason,
                    replication_task_name, dag.dag_id, startdate, stopdate)
                logging.error(replication_task_name + "\
                     dms replication task stopped, due to: " + reason)
                print(e)
                exit(1)
    dms_info = get_dms_task_info(replication_task_name, client)
    startdate = dms_info['ReplicationTasks'][0]['ReplicationTaskStats'][
        'StartDate']
    stopdate = dms_info['ReplicationTasks'][0]['ReplicationTaskStats'][
        'StopDate']
    DMS_AUDIT.dms_audit(dms_arn, client, success_flag, reason,
                        replication_task_name, dag.dag_id, startdate, stopdate)
    logging.info(' DMS replication task complete')


def copy_data(ti):
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    logging.info('Starting copy from S3 to snowflake')
    client = boto3.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['snf_warehouse'],
              'database': sf_secret['snf_database'],
              'schema': sf_secret['snf_schema'],
              'snowflake_role': sf_secret['snf_role']
              }
    snf_raw_db = sf_secret['snf_raw_db']
    snf_database = sf_secret['snf_database']
    snf_schema = sf_secret['snf_schema']
    snf_stg_sch = sf_secret['snf_stg_sch']
    cur = SnowflakeCursor(params)
    s = snowflake_audit()

    try:
        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimAccount', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db +
                        "."+snf_stg_sch+".STG_DimAccount")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimAccount FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimAccount_incr/ " +
                "FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch + ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute("CALL " + snf_database +
                        ".EDW_DBO_REPLICA.SP_DIMACCOUNT_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimAccountTree', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".DimAccountTree")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimAccountTree FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimAccountTree_incr/" +
                " FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimAgent', snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db +
                        "."+snf_stg_sch+".STG_DimAgent")
            logger.info(cur.fetch_single_element())
            cur.execute("COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                        ".STG_DimAgent FROM @" + snf_raw_db +
                        "." + snf_stg_sch +
                        ".STG_EDW_REPLICATION/vwz_snf_DimAgent_incr/ " +
                        "FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                        "." + snf_stg_sch +
                        ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute("CALL " + snf_database +
                        ".EDW_DBO_REPLICA.SP_DIMAGENT_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimBudgetMetricType',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimBudgetMetricType")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimBudgetMetricType FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimBudgetMetricType_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch + ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimCharge', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db +
                        "."+snf_stg_sch+".STG_DimCharge")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimCharge FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimCharge_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute("CALL " + snf_database +
                        ".EDW_DBO_REPLICA.SP_DIMCHARGE_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimDepartment', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE " + snf_raw_db + "." +
                        snf_stg_sch + ".STG_DimDepartment")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimDepartment FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimDepartment_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute("CALL " + snf_database +
                        ".EDW_DBO_REPLICA.SP_DIMDEPARTMENT_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimGeneralLedgerBook',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimGeneralLedgerBook")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimGeneralLedgerBook FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimGeneralLedgerBook_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute("CALL " + snf_database +
                        ".EDW_DBO_REPLICA.SP_DIMGENERALLEDGERBOOK_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHistoricalSameStorePropertyGroup',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".DimHistoricalSameStorePropertyGroup")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHistoricalSameStorePropertyGroup FROM @" +
                snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_DimHistoricalSameStorePropertyGroup_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusAgedInventory',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimHomeStatusAgedInventory")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHomeStatusAgedInventory FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_DimHomeStatusAgedInventory_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusExposure',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimHomeStatusExposure")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHomeStatusExposure FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHomeStatusExposure_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusInventory',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimHomeStatusInventory")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHomeStatusInventory FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHomeStatusInventory_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusMonthToMonth',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimHomeStatusMonthToMonth")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHomeStatusMonthToMonth FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHomeStatusMonthToMonth_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusOccupancy',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimHomeStatusOccupancy")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHomeStatusOccupancy FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHomeStatusOccupancy_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusOperatingAvailable',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimHomeStatusOperatingAvailable")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHomeStatusOperatingAvailable FROM @" +
                snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_DimHomeStatusOperatingAvailable_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusRentReady',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimHomeStatusRentReady")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHomeStatusRentReady FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHomeStatusRentReady_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch + ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusSmart',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimHomeStatusSmart")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimHomeStatusSmart FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHomeStatusSmart_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch + ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHomeStatusYardi',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimHomeStatusYardi")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimHomeStatusYardi FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHomeStatusYardi_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch + ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMHOMESTATUSYARDI_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHouseholdEvent',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimHouseholdEvent")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimHouseholdEvent FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHouseholdEvent_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMHOUSEHOLDEVENT_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHouseholdType1',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimHouseholdType1")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimHouseholdType1 FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHouseholdType1_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMHOUSEHOLDTYPE1_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimHouseholdType2',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimHouseholdType2")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimHouseholdType2 FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimHouseholdType2_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMHOUSEHOLDTYPE2_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimLeadInfoContactType',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimLeadInfoContactType")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimLeadInfoContactType FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimLeadInfoContactType_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimLeadInfoLeadStatus',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimLeadInfoLeadStatus")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimLeadInfoLeadStatus FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimLeadInfoLeadStatus_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMLEADINFOLEADSTATUS_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimLeadInfoLeadUniqueness',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimLeadInfoLeadUniqueness")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimLeadInfoLeadUniqueness FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimLeadInfoLeadUniqueness_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimLeadSource', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db +
                        "."+snf_stg_sch+".STG_DimLeadSource")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimLeadSource FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimLeadSource_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMLEADSOURCE_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimLeaseInfo', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database +
                        "."+snf_schema+".DimLeaseInfo")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimLeaseInfo FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimLeaseInfo_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimLeaseRentCalcType',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimLeaseRentCalcType")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimLeaseRentCalcType FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimLeaseRentCalcType_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimLeaseResolution',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimLeaseResolution")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimLeaseResolution FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimLeaseResolution_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimProductType1', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimProductType1")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimProductType1 FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimProductType1_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMPRODUCTTYPE1_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimProductType2', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimProductType2")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimProductType2 FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimProductType2_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMPRODUCTTYPE2_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimProduct_PropertyCodeReplacementMap',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"."+snf_schema +
                        ".DimProduct_PropertyCodeReplacementMap")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimProduct_PropertyCodeReplacementMap FROM @" +
                snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_DimProduct_PropertyCodeReplacementMap_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimResidentChargeInfo_DebitCredit',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+".\
                " + snf_schema+".DimResidentChargeInfo_DebitCredit")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimResidentChargeInfo_DebitCredit FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_DimResidentChargeInfo_DebitCredit_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimScenario', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database +
                        "."+snf_schema+".DimScenario")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimScenario FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimScenario_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimSharedServicesAllocationRule',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimSharedServicesAllocationRule")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimSharedServicesAllocationRule FROM @" +
                snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_DimSharedServicesAllocationRule_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMSHAREDSERVICESALLOCATIONRULE_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimShowingResult',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimShowingResult")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimShowingResult FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimShowingResult_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMSHOWINGRESULT_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimTurnInfo', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db +
                        "."+snf_stg_sch+".STG_DimTurnInfo")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimTurnInfo FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimTurnInfo_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMTURNINFO_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimVirtualLedger',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimVirtualLedger")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimVirtualLedger FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimVirtualLedger_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimVirtualLedgerGroup',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".DimVirtualLedgerGroup")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".DimVirtualLedgerGroup FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimVirtualLedgerGroup_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'DimOccupant',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_raw_db+"." +
                        snf_stg_sch+".STG_DimOccupant")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_raw_db + "." + snf_stg_sch +
                ".STG_DimOccupant FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_DimOccupant_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DIMOCCUPANT_MERGE()")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactApplication', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactApplication")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactApplication  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactApplication_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactBudgetMetric',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "Truncate TABLE " + snf_database + "." + snf_schema + "\
                .FactBudgetMetric")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactBudgetMetric  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactBudgetMetric_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactDailyHomeStatusSnapshot',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema + "\
                .FactDailyHomeStatusSnapshot")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactDailyHomeStatusSnapshot  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_FactDailyHomeStatusSnapshot_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " +
                snf_raw_db + "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'MTMDAYSDISCREPANCY',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".MTMDAYSDISCREPANCY")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".MTMDAYSDISCREPANCY FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_MtmDaysDiscrepancy_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'MTMDAYSUPDATELOG',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".MTMDAYSUPDATELOG")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".MTMDAYSUPDATELOG FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_MtmDaysUpdateLog_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'VwFactDailyHomeStatusSnapshotMaterialized',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".VwFactDailyHomeStatusSnapshotMaterialized")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".VwFactDailyHomeStatusSnapshotMaterialized  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_vwFactDailyHomeStatusSnapshotMaterialized_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " +
                snf_raw_db + "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactGeneralLedgerSnapshot',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "CALL " + snf_database +
                ".EDW_DBO_REPLICA.SP_DELETE_REPLICA()")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactGeneralLedgerSnapshot  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_FactGeneralLedgerSnapshot_incr/  \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactHistoricalSameStorePropertyGroupMap',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema + "\
                .FactHistoricalSameStorePropertyGroupMap")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactHistoricalSameStorePropertyGroupMap  FROM @" +
                snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_FactHistoricalSameStorePropertyGroupMap_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactHouseholdEvent',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema + "\
                .FactHouseholdEvent")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactHouseholdEvent  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactHouseholdEvent_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactLead', snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactLead")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactLead  FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactLead_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactLease', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactLease")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactLease FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactLease_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactLedgerGroupLedgerMap',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactLedgerGroupLedgerMap")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactLedgerGroupLedgerMap  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactLedgerGroupLedgerMap_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactListing', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactListing")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema + ".FactListing\
                 FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactListing_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactListing', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactPropertyListProperty")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactPropertyListProperty  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactPropertyListProperty_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactRenewal', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactRenewal")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema + ".FactRenewal\
                 FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactRenewal_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactResidentCharge',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactResidentCharge")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactResidentCharge  FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactResidentCharge_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactResidentChargeDeliquencySnapshot',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactResidentChargeDeliquencySnapshot")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactResidentChargeDeliquencySnapshot  FROM @" +
                snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/" +
                "vwz_snf_FactResidentChargeDeliquencySnapshot_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactShareCountSnapshot',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".FactShareCountSnapshot")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactShareCountSnapshot FROM @" + snf_raw_db + "." +
                snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactShareCountSnapshot_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactShowing', snf_schema,
                          dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactShowing")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema + ".FactShowing\
                 FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactShowing_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FactTurn', snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactTurn")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactTurn  FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactTurn_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'VWFACTMOVEINMATERIALIZED',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".VWFACTMOVEINMATERIALIZED")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".VWFACTMOVEINMATERIALIZED FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_vwFactMoveInMaterialized_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'VWFACTLEASEMATERIALIZED',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".VWFACTLEASEMATERIALIZED")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".VWFACTLEASEMATERIALIZED FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_vwFactLeaseMaterialized_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'OPSCUSTOMER',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".OPSCUSTOMER")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".OPSCUSTOMER FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_OpsCustomer_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'OPSPRODUCT',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".OPSPRODUCT")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".OPSPRODUCT FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_OpsProduct_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'OPSLEASE',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".OPSLEASE")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".OPSLEASE FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_OpsLease_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'GENERALLEDGERSUMMARY_AGGREGATED',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".GENERALLEDGERSUMMARY_AGGREGATED")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".GENERALLEDGERSUMMARY_AGGREGATED FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_GeneralLedgerSummary_Aggregated_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'GENERALLEDGERSUMMARYBUDGET',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".GENERALLEDGERSUMMARYBUDGET")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".GENERALLEDGERSUMMARYBUDGET FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_Generalledgersummarybudget_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'FACTDAILYRESIDENTCHARGEDELINQUENCYSNAPSHOT', snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".FactDailyResidentChargeDelinquencySnapshot")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema +
                ".FactDailyResidentChargeDelinquencySnapshot  FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_FactDailyResidentChargeDelinquencySnapshot_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'VWTABLESTATS',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute(
                "TRUNCATE TABLE " + snf_database + "." + snf_schema +
                ".VWTABLESTATS")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".VWTABLESTATS \
                FROM @" + snf_raw_db + "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_vwTableStats_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'VWSHAREDSERVICESALLOCATIONMATCHMATERIALIZED',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".VWSHAREDSERVICESALLOCATIONMATCHMATERIALIZED")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".VWSHAREDSERVICESALLOCATIONMATCHMATERIALIZED FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_vwsharedservicesallocationmatchmaterialized_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            print("Start ETL Job")
            s.start_audit(cur, 'EDW_DAILY_LOAD_STATS',
                          snf_schema, dag.dag_id, 'copy_data')
            cur.execute("TRUNCATE TABLE "+snf_database+"." +
                        snf_schema+".EDW_DAILY_LOAD_STATS")
            logger.info(cur.fetch_single_element())
            cur.execute(
                "COPY  INTO " + snf_database + "." + snf_schema +
                ".EDW_DAILY_LOAD_STATS FROM @" + snf_raw_db +
                "." + snf_stg_sch +
                ".STG_EDW_REPLICATION/vwz_snf_vwDailyEdwLoadStats_incr/ \
                FILE_FORMAT = ( FORMAT_NAME = " + snf_raw_db +
                "." + snf_stg_sch +
                ".PIPE_DELIMITED_FILES_FORMAT_REP ) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)
        cur.close()
    except Exception as e:
        print(e)
        raise (e)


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

budget_trigger_var = Variable.get("budget_planning_trigger_flag")

if budget_trigger_var == 'True':
    trigger_budget_planning_dag = TriggerDagRunOperator(
        task_id="trigger_budget_planning_dag",
        trigger_dag_id="BUDGET_PLANNING_AUTOMATION_DAG",
        wait_for_completion=False,
        dag=dag
    )

    start_dms_task >> copy_task >> trigger_budget_planning_dag

else:
    start_dms_task >> copy_task
