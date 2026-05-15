import psycopg2
import boto3
import logging


class DMS_AUDIT:

    def ssm_get_audit_data(ssm_client):
        rds_host_param = ssm_client.get_parameter(
            Name='/users/governance_rds/endpoint', WithDecryption=True)
        rds_host_value = rds_host_param.get('Parameter').get('Value')

        rds_database_value = 'warehouse'

        rds_user_param = ssm_client.get_parameter(
            Name='/users/governance_rds/user', WithDecryption=True)
        rds_user_value = rds_user_param.get('Parameter').get('Value')

        rds_pw_param = ssm_client.get_parameter(
            Name='/users/governance_rds/password', WithDecryption=True)
        rds_pw_value = rds_pw_param.get('Parameter').get('Value')

        conn_params = {
                        'host': rds_host_value, 'database': rds_database_value,
                        'user': rds_user_value, 'password': rds_pw_value}

        return conn_params

    def dms_audit(
                    dmsarn, client, success_flag, reason,
                    replication_task_name, dag_id,
                    start_date, stop_date):

        logger = logging.getLogger("DMS")
        extra = {'message': 'DMS'}
        try:
            response = client.describe_table_statistics(
                ReplicationTaskArn=dmsarn
            )

            # To Fetch Parameters
            session = boto3.session.Session()
            ssm_client = session.client('ssm', region_name='us-east-1')
            audit_conn_params = DMS_AUDIT.ssm_get_audit_data(ssm_client)

            # Postgres Connection
            conn_args = dict(
                host=audit_conn_params['host'],
                database=audit_conn_params['database'],
                user=audit_conn_params['user'],
                password=audit_conn_params['password'],
                port='5432')
            conn = psycopg2.connect(**conn_args)
            audit_cur = conn.cursor()

            # Audit Table Insertion
            for data in response['TableStatistics']:
                # Success Transaction case
                if success_flag == 1:
                    schemaname = data['SchemaName']
                    tablename = data['TableName']
                    recsparsed = data['FullLoadRows']
                    inserts = data['Inserts']
                    updates = data['Updates']
                    deletes = data['Deletes']
                    audit_cur.execute(f'''INSERT INTO etlaudit.ETL_JOB_STATUS(
                        job_id, job_start_ts,job_end_ts,schema_name,table_name,
                        task_id,job_type, dag_id,dag_run_exec_date, job_status,
                        recs_parsed,recs_staged, recs_inserted,recs_updated,
                        recs_deleted) values (nextval(
                        'etlaudit.etl_job_id_seq'),'{start_date}','{stop_date}'
                        ,'{schemaname}','{tablename}','{replication_task_name}'
                        ,'DMS','{dag_id}',Current_date,'SUCCESS',{recsparsed},
                        0,{inserts},{updates},{deletes})''')
                    audit_cur.execute("COMMIT")
                    extra_dict = extra.update({
                        'dag_name': dag_id, 'target_table': tablename,
                        'target_schema': schemaname, 'job_type': 'Airflow',
                        'task_id': replication_task_name, 'status': 'SUCCESS'})
                    logger.info(extra_dict)
                # Failure Transaction case
                else:
                    schemaname = data['SchemaName']
                    tablename = data['TableName']
                    recsparsed = 0
                    inserts = 0
                    updates = 0
                    deletes = 0
                    audit_cur.execute(f'''INSERT INTO etlaudit.ETL_JOB_STATUS(
                        job_id, job_start_ts,job_end_ts,schema_name,table_name,
                        task_id,job_type, dag_id,dag_run_exec_date, job_status,
                        recs_parsed,recs_staged, recs_inserted,recs_updated,
                        recs_deleted,failure_reason) values (nextval(
                        'etlaudit.etl_job_id_seq'),'{start_date}','{stop_date}',
                        '{schemaname}','{tablename}','{replication_task_name}',
                        'DMS','{dag_id}',Current_date,'FAILURE',{recsparsed},0,
                        {inserts},{updates},{deletes},'{reason}')''')
                    audit_cur.execute("COMMIT")
                    extra_dict = extra.update({
                        'dag_name': dag_id, 'target_table': tablename,
                        'target_schema': schemaname, 'job_type': 'Airflow',
                        'task_id': replication_task_name, 'status': 'FAILURE'})
                    logger.error(extra_dict)
            audit_cur.close()

        except Exception as err:
            raise (err)
