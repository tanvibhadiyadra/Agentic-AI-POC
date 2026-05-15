from typing import Mapping, Sequence, Any, Optional
import logging
import psycopg2
import boto3


def _get_counts_from_result(
        cur,
        result_row: Sequence[Any],
        job_result: Mapping[str, int]
) -> None:
    """Get insert/update/delete counts from SQL statement result."""

    for col_ind, col_val in enumerate(result_row):
        col_desc = cur.cur.description[col_ind][0]
        if col_desc == 'number of rows inserted':
            job_result['recs_inserted'] = job_result.get(
                'recs_inserted', 0) + col_val
        elif col_desc == 'number of rows updated':
            job_result['recs_updated'] = job_result.get(
                'recs_updated', 0) + col_val
        if col_desc == 'number of rows deleted':
            job_result['recs_deleted'] = job_result.get(
                'recs_deleted', 0) + col_val

    if 'recs_deleted' not in job_result:
        job_result['recs_deleted'] = 0

    if 'recs_updated' not in job_result:
        job_result['recs_updated'] = 0

    if 'recs_inserted' not in job_result:
        job_result['recs_inserted'] = 0

    job_result['recs_parsed'] = 0


def _get_copy_counts_from_result(
        result: Sequence[Any],
        job_result: Mapping[str, int]
):
    if len(result) == 1 and len(result[0]) == 1:
        logging.info("no new files loaded")
        job_result['recs_inserted'] = 0
    else:
        if 'data_file_urls' not in job_result:
            job_result['data_file_urls'] = []
            job_result['recs_inserted'] = 0
            for row in result:
                job_result['data_file_urls'].append(('STAGE', row[0]))
                job_result['recs_inserted'] += int(row[2])
    job_result['recs_parsed'] = 0
    job_result['recs_updated'] = 0
    job_result['recs_deleted'] = 0

    return


def ssm_get_audit_data(ssm_client):
    rds_host_param = ssm_client.get_parameter(
        Name=' /users/governance_rds/endpoint', WithDecryption=True)
    rds_host_value = rds_host_param.get('Parameter').get('Value')

    rds_database_value = 'warehouse'

    rds_user_param = ssm_client.get_parameter(
        Name='/users/governance_rds/user', WithDecryption=True)
    rds_user_value = rds_user_param.get('Parameter').get('Value')

    rds_pw_param = ssm_client.get_parameter(
        Name='/users/governance_rds/password', WithDecryption=True)
    rds_pw_value = rds_pw_param.get('Parameter').get('Value')

    conn_params = {'host': rds_host_value, 'database': rds_database_value,
                   'user': rds_user_value, 'password': rds_pw_value}

    return conn_params


def _str_sql_lit(val: Optional[str]) -> str:
    """Make SQL string literal expression from the specified string value."""
    return "'" + val.replace("'", "''") + "'" if val is not None else 'NULL'


class snowflake_audit:
    logger = logging.getLogger("Snowflake")
    extra = {
              'name': 'Snowflake'
            }

    def start_audit_conn(self):
        audit_conn = psycopg2.connect(
            host=self.audit_conn_params['host'],
            database=self.audit_conn_params['database'],
            user=self.audit_conn_params['user'],
            password=self.audit_conn_params['password'],
            port='5432'
        )
        return audit_conn

    def start_audit(self, cur, table_name, schema_name, dag_id, task_id):
        # allocate job id
        try:
            self.job_result = {}
            self.cur = cur
            session = boto3.session.Session()
            ssm_client = session.client('ssm', region_name='us-east-1')
            self.audit_conn_params = ssm_get_audit_data(ssm_client)
            audit_conn = self.start_audit_conn()
            audit_cur = audit_conn.cursor()
            sql = ('''SELECT nextval('etlaudit.etl_job_id_seq')''')
            audit_cur.execute(sql)
            job_id = audit_cur.fetchone()
            job_id = str(job_id[0]).replace('(', '').replace(',)', '')
            self.job_id = job_id
            logging.info("job_id is %s", (job_id))
            extra_dict = self.extra.update({
                'dag_name': dag_id, 'target_table': table_name,
                'target_schema': schema_name, 'job_type': 'Airflow',
                'task_id': task_id, 'status': 'RUNNING'})
            self.logger.info(extra_dict)
            sql = f''' INSERT INTO etlaudit.ETL_JOB_STATUS (
                              JOB_ID,
                              JOB_START_TS,
                              SCHEMA_NAME,
                              TABLE_NAME,
                              JOB_TYPE,
                              DAG_ID,
                              DAG_RUN_EXEC_DATE,
                              JOB_STATUS,
                              RECS_PARSED,
                              RECS_STAGED,
                              RECS_INSERTED,
                              RECS_UPDATED,
                              RECS_DELETED,
                              task_id) VALUES
                              ({job_id}, current_timestamp,
                              '{schema_name}',
                              '{table_name}',
                              'Ingestion',
                              '{dag_id}',Current_date, 'RUNNING', 0, 0, 0, 0,
                               0,'{task_id}')
                              '''

            audit_cur.execute(sql)
            audit_cur.execute('Commit')
        except Exception as err:
            self.extra['status'] = err
            self.logger.error(self.extra)
            raise err
        finally:
            audit_conn.close()

    def end_success_audit(self, res):
        try:
            audit_conn = self.start_audit_conn()
            audit_cur = audit_conn.cursor()
            res2 = res[0]
            res3 = res2[0]
            if str(res3).find("s3") == -1:
                _get_counts_from_result(self.cur, res[0], self.job_result)
            else:
                _get_copy_counts_from_result(res, self.job_result)
            self.extra.update({'status': 'SUCCESS'})
            self.logger.info(self.extra)
            print(self.job_result['recs_inserted'])

            sql = (f"UPDATE etlaudit.ETL_JOB_STATUS"
                   f" SET JOB_END_TS = CURRENT_TIMESTAMP"
                   f", JOB_STATUS = 'SUCCESS'"
                   f", RECS_PARSED = {self.job_result['recs_parsed']}"
                   f", RECS_INSERTED = {self.job_result['recs_inserted']}"
                   f", RECS_UPDATED = {self.job_result['recs_updated']}"
                   f", RECS_DELETED = {self.job_result['recs_deleted']}"
                   f" WHERE JOB_ID = {self.job_id}"
                   )

            audit_cur.execute(sql)
            audit_cur.execute('Commit')
        # error executing the job
        except Exception as err:
            self.extra['status'] = err
            self.logger.error(self.extra)
            raise err
        finally:
            audit_conn.close()

    def start_s3_audit(self, table_name, schema_name, dag_id, task_id):
        # allocate job id
        try:
            self.job_result = {}
            session = boto3.session.Session()
            ssm_client = session.client('ssm', region_name='us-east-1')
            self.audit_conn_params = ssm_get_audit_data(ssm_client)
            audit_conn = self.start_audit_conn()
            audit_cur = audit_conn.cursor()
            sql = ('''SELECT nextval('etlaudit.etl_job_id_seq')''')
            audit_cur.execute(sql)
            job_id = audit_cur.fetchone()
            job_id = str(job_id[0]).replace('(', '').replace(',)', '')
            self.job_id = job_id
            logging.info("job_id is %s", (job_id))
            extra_dict = self.extra.update({
                'dag_name': dag_id, 'target_table': table_name,
                'target_schema': schema_name, 'job_type': 'Airflow',
                'task_id': task_id, 'status': 'RUNNING'})
            self.logger.info(extra_dict)
            sql = f''' INSERT INTO etlaudit.ETL_JOB_STATUS (
                              JOB_ID,
                              JOB_START_TS,
                              SCHEMA_NAME,
                              TABLE_NAME,
                              JOB_TYPE,
                              DAG_ID,
                              DAG_RUN_EXEC_DATE,
                              JOB_STATUS,
                              RECS_PARSED,
                              RECS_STAGED,
                              RECS_INSERTED,
                              RECS_UPDATED,
                              RECS_DELETED,
                              task_id) VALUES
                              ({job_id}, current_timestamp,
                              '{schema_name}',
                              '{table_name}',
                              'Ingestion',
                              '{dag_id}',Current_date, 'RUNNING', 0, 0, 0, 0,
                               0,'{task_id}')
                              '''

            audit_cur.execute(sql)
            audit_cur.execute('Commit')
        except Exception as err:
            self.extra['status'] = err
            self.logger.error(self.extra)
            raise err
        finally:
            audit_conn.close()

    def end_failure_audit(self, err):
        try:
            error = _str_sql_lit(type(err).__name__ + ': ' + str(err))
            audit_conn = self.start_audit_conn()
            audit_cur = audit_conn.cursor()
            sql = (f"UPDATE etlaudit.ETL_JOB_STATUS"
                   f" SET JOB_END_TS = CURRENT_TIMESTAMP"
                   f", JOB_STATUS = 'FAILURE'"
                   f", FAILURE_REASON =  {error}"
                   f" WHERE JOB_ID = {self.job_id}"
                   )

            audit_cur.execute(sql)
            audit_cur.execute('Commit')
            self.extra.update({'status': 'FAILED', 'FAILURE_REASON': error})
            self.logger.error(self.extra)
        except Exception as err:
            self.extra['status'] = err
            self.logger.error(self.extra)
            raise err
        finally:
            audit_conn.close()

    def s3_success_audit(self, size):
        try:
            audit_conn = self.start_audit_conn()
            audit_cur = audit_conn.cursor()
            sql = (f"UPDATE etlaudit.ETL_JOB_STATUS"
                   f" SET JOB_END_TS = CURRENT_TIMESTAMP"
                   f", JOB_STATUS = 'SUCCESS'"
                   f", RECS_PARSED = '0'"
                   f", RECS_INSERTED = {size}"
                   f", RECS_UPDATED = '0'"
                   f", RECS_DELETED = '0'"
                   f" WHERE JOB_ID = {self.job_id}"
                   )
            audit_cur.execute(sql)
            audit_cur.execute('Commit')
            self.extra.update({'status': 'SUCCESS'})
            self.logger.info(self.extra)
        except Exception as err:
            self.extra['status'] = err
            self.logger.error(self.extra)
            raise err
        finally:
            audit_conn.close()
