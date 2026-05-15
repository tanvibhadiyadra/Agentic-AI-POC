from typing import Optional
import logging
from datetime import date
from custom.common.aws_utility import aws_utility
import psycopg2
from custom.common.snowflake_utility import SnowflakeCursor
import requests
from airflow.models import Variable


class DBT_AUDIT:

    def ssm_get_audit_data():

        ssm_client = aws_utility.create_client('ssm')
        ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/governance_rds/')
        rds_host_value = ssm_params.get('/users/governance_rds/endpoint')

        rds_database_value = 'warehouse'

        rds_user_value = ssm_params.get('/users/governance_rds/user')
        rds_pw_value = ssm_params.get('/users/governance_rds/password')

        conn_params = {'host': rds_host_value, 'database': rds_database_value,
                       'user': rds_user_value, 'password': rds_pw_value}
        logging.info("Passing RDS Credentials.")

        return conn_params

    def get_snowflake_info():
        ssm_client = aws_utility.create_client('ssm')
        env_value = aws_utility.get_param_value(ssm_client, 'env')
        ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
        snf_acc_value = ssm_params.get('/users/snowflake/account')
        snf_user_value = ssm_params.get('/users/snowflake/account/user')

        dbt_token_value = aws_utility.get_param_value(ssm_client, '/dbt/token')

        dbt_account_value = aws_utility.get_param_value(ssm_client, '/dbt/account_id')
        dbt_account_id = int(dbt_account_value)

        env_var = {
            'env': env_value,
            'snf_account': snf_acc_value,
            'snf_user': snf_user_value
        }
        env_var['database'] = 'SNOWFLAKE'
        env_var['schema'] = 'ACCOUNT_USAGE'

        if env_value == "prod":
            env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
        else:
            env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'

        env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"

        logging.info("Passing Snowflake Credentials.")

        return env_var, dbt_token_value, dbt_account_id

    def audit_pending_dbt_runs():
        logging.info('Entered DBT Audit module to Audit DBT_PENDING records')
        try:
            audit_conn_params = DBT_AUDIT.ssm_get_audit_data()

            # Postgres Connection
            conn_args = dict(
                host=audit_conn_params['host'],
                database=audit_conn_params['database'],
                user=audit_conn_params['user'],
                password=audit_conn_params['password'],
                port='5432')
            conn = psycopg2.connect(**conn_args)
            audit_cur = conn.cursor()

            try:
                custom_audit_query = Variable.get('custom_postgres_query', default_var=None)
                if custom_audit_query in ("", '', 'None', 'null', 'none'):
                    custom_audit_query = None
                logging.info(custom_audit_query)
            except Exception:
                custom_audit_query = None

            sql_query = '''SELECT task_id,
                dag_id,
                dbt_job_run_id,
                dag_run_exec_date
            FROM etlaudit.etl_job_status
            WHERE job_status = 'DBT_PENDING' and dag_run_exec_date >= (CURRENT_DATE - INTERVAL '2 day');'''

            if custom_audit_query:
                sql_query = custom_audit_query

            audit_cur.execute(sql_query)
            audit_data = audit_cur.fetchall()

            logging.info(audit_data)
            for i in range(len(audit_data)):
                DBT_AUDIT.dbt_audit_capture(
                    audit_data[i][2], audit_data[i][0], audit_data[i][1],
                    audit_data[i][3])

            audit_cur.close()

        except Exception as err:
            logging.info('Failed to fetch the DBT_PENDING\
                         records from Audit RDS, ', err)
            raise (err)

    def dbt_audit(dbt_run_id, task_id, dag_id):
        logging.info('Collecting DBT run data to Audit.')
        logging.info('DAG Id : ', dag_id, ' ,Task Id : ',
                     task_id, ' ,DBT Run Id : ', dbt_run_id)
        try:

            audit_conn_params = DBT_AUDIT.ssm_get_audit_data()

            # Postgres Connection
            conn_args = dict(
                host=audit_conn_params['host'],
                database=audit_conn_params['database'],
                user=audit_conn_params['user'],
                password=audit_conn_params['password'],
                port='5432')
            conn = psycopg2.connect(**conn_args)
            audit_cur = conn.cursor()

            audit_cur.execute(
                f'''INSERT INTO etlaudit.ETL_JOB_STATUS(job_id,
                                job_start_ts,
                                job_end_ts,
                                schema_name,
                                table_name,
                                task_id,
                                job_type,
                                dag_id,
                                dag_run_exec_date,
                                job_status,
                                recs_parsed,
                                recs_staged,
                                recs_inserted,
                                recs_updated,
                                recs_deleted,
                                failure_reason,
                                dbt_job_run_id) values
                                (nextval('etlaudit.etl_job_id_seq'),
                                    Current_timestamp,
                                    Current_timestamp,
                                    'dbt-schema',
                                    'dbt-table',
                                    '{task_id}',
                                    'DBT',
                                    '{dag_id}',
                                    Current_date,
                                    'DBT_PENDING',
                                    0,
                                    0,
                                    0,
                                    0,
                                    0,
                                    NULL,
                                    '{dbt_run_id}')''')
            audit_cur.execute("COMMIT")

        except Exception as err:
            raise (err)

    def _str_sql_lit(val: Optional[str]) -> str:
        # Make SQL string literal expression from the specified string value.
        return "'" + val.replace("'", "") + "'" if val is not None else 'None'

    def get_query_id(run_id, dbt_token, dbt_account_id):
        """Get the List of query id for the run"""

        headers = {
            "Authorization": f"Token {dbt_token}"
        }

        dbt_api_endpoint = f"https://al655.us1.dbt.com/api/v2/accounts/{dbt_account_id}/runs/{run_id}"

        step_response = requests.get(
            f"{dbt_api_endpoint}/?include_related=[\"run_steps\"]",
            headers=headers, timeout=200)
        step_response_body = step_response.json()
        query_id_list = ['', '']

        # ieterate through each step and fetch resonse and then get the results of the step
        for step in step_response_body['data']['run_steps']:
            if 'seed' not in step['name']:
                run_result_response = requests.get(
                    f"{dbt_api_endpoint}/artifacts/run_results.json?step={step['index']}",
                    headers=headers, timeout=600)
                # each step doesn't require to get response as for each run
                # it will have git clone etc, etc steps are there.
                # we wont get the response so we have filter the data which has response
                if run_result_response.status_code == 200:
                    run_results_response_body = run_result_response.json()
                    for i in range(len(run_results_response_body['results'])):
                        query_id_list.append(
                            run_results_response_body
                            ['results'][i]['adapter_response']
                            ['query_id']
                            if
                            run_results_response_body['results'][i]
                            ['status'] == "success" else '')
        return query_id_list

    def dbt_audit_capture(dbt_run_id, task_id, dag_id,
                          dag_run_exec_date: date):
        try:

            audit_conn_params = DBT_AUDIT.ssm_get_audit_data()

            # Postgres Connection
            conn_args = dict(
                host=audit_conn_params['host'],
                database=audit_conn_params['database'],
                user=audit_conn_params['user'],
                password=audit_conn_params['password'],
                port='5432')
            conn = psycopg2.connect(**conn_args)
            audit_cur = conn.cursor()

            snowflake_credentials, dbt_token, dbt_account_id = DBT_AUDIT.get_snowflake_info()

            query_id_list = tuple(DBT_AUDIT.get_query_id(
                dbt_run_id, dbt_token, dbt_account_id))

            # Snowflake Connection
            params = {'snowflake_user': snowflake_credentials['snf_user'],
                      'account': snowflake_credentials['snf_account'],
                      'warehouse': snowflake_credentials['warehouse'],
                      'database': snowflake_credentials['database'],
                      'schema': snowflake_credentials['schema'],
                      'snowflake_role': 'sysadmin'
                      }
            snowflake_cursor = SnowflakeCursor(params)

            # where condition in the query includes
            # (for seed we need to get based on run_id and materizarion = seed)
            # and for model or other we will get based on query_id as
            # we don't have query_id for the seeds from the responses.
            snowflake_query = f"""WITH T AS
            (
            SELECT QUERY_ID,
                    SCHEMA_NAME,
                    QUERY_TAG,
                    WAREHOUSE_SIZE,
                    EXECUTION_STATUS,
                    ERROR_MESSAGE,
                    CONVERT_TIMEZONE('America/Los_Angeles', 'UTC', START_TIME) AS START_TIME_UTC,
                    CONVERT_TIMEZONE('America/Los_Angeles', 'UTC', END_TIME)   AS END_TIME_UTC,
                    TOTAL_ELAPSED_TIME,
                    ROWS_PRODUCED,
                    ROWS_INSERTED,
                    ROWS_UPDATED,
                    ROWS_DELETED,
                    QUERY_LOAD_PERCENT
            FROM snowflake.account_usage.query_history
            WHERE QUERY_ID IN {query_id_list}
            )
            SELECT MIN(START_TIME_UTC) AS job_start_ts,
                MAX(END_TIME_UTC) AS job_end_ts,
                schema_name,
                TRY_PARSE_JSON(REPLACE(REPLACE(QUERY_TAG, '\n', ''), ' ', '')):DBT_MODEL_METADATA:DBT_MODEL_NAME::STRING AS table_name,
                '{task_id}' as task_id,
                'DBT' as job_type,
                '{dag_id}' as dag_id,
                DATE '{dag_run_exec_date}' as dag_run_exec_date,
                MIN(EXECUTION_STATUS) AS job_status,
                0 AS recs_parsed,
                0 AS recs_staged,
                SUM(rows_inserted) AS recs_inserted,
                SUM(rows_updated) AS recs_updated,
                SUM(rows_deleted) AS recs_deleted,
                MAX(ERROR_MESSAGE) AS ERROR_MESSAGE
            FROM T
            GROUP BY schema_name,table_name"""

            snowflake_cursor.execute(snowflake_query)
            audit_data = snowflake_cursor.fetchall()

            if (len(audit_data) != 0):
                for i in range(len(audit_data)):

                    if str({audit_data[i][14]}) != '{None}':

                        failure_reason = DBT_AUDIT._str_sql_lit(
                            str({audit_data[i][14]}))

                        sql_query = f'''INSERT INTO etlaudit.ETL_JOB_STATUS
                        (job_id,
                                    job_start_ts,
                                    job_end_ts,
                                    schema_name,
                                    table_name,
                                    task_id,
                                    job_type,
                                    dag_id,
                                    dag_run_exec_date,
                                    job_status,
                                    recs_parsed,
                                    recs_staged,
                                    recs_inserted,
                                    recs_updated,
                                    recs_deleted,
                                    failure_reason,
                                    dbt_job_run_id) values
                                    (nextval('etlaudit.etl_job_id_seq'),
                                        '{audit_data[i][0]}',
                                        '{audit_data[i][1]}',
                                        '{audit_data[i][2]}',
                                        '{audit_data[i][3]}',
                                        '{audit_data[i][4]}',
                                        '{audit_data[i][5]}',
                                        '{audit_data[i][6]}',
                                        cast('{dag_run_exec_date}' as date),
                                        '{audit_data[i][8]}',
                                        '{audit_data[i][9]}',
                                        {audit_data[i][10]},
                                        {audit_data[i][11]},
                                        {audit_data[i][12]},
                                        {audit_data[i][13]},
                                        {failure_reason},
                                        '{dbt_run_id}') '''
                    else:
                        sql_query = f'''INSERT INTO etlaudit.ETL_JOB_STATUS
                        (job_id,
                                    job_start_ts,
                                    job_end_ts,
                                    schema_name,
                                    table_name,
                                    task_id,
                                    job_type,
                                    dag_id,
                                    dag_run_exec_date,
                                    job_status,
                                    recs_parsed,
                                    recs_staged,
                                    recs_inserted,
                                    recs_updated,
                                    recs_deleted,
                                    failure_reason,
                                    dbt_job_run_id) values
                                    (nextval('etlaudit.etl_job_id_seq'),
                                        '{audit_data[i][0]}',
                                        '{audit_data[i][1]}',
                                        '{audit_data[i][2]}',
                                        '{audit_data[i][3]}',
                                        '{audit_data[i][4]}',
                                        '{audit_data[i][5]}',
                                        '{audit_data[i][6]}',
                                        cast('{dag_run_exec_date}' as date),
                                        '{audit_data[i][8]}',
                                        '{audit_data[i][9]}',
                                        {audit_data[i][10]},
                                        {audit_data[i][11]},
                                        {audit_data[i][12]},
                                        {audit_data[i][13]},
                                        NULL,
                                        '{dbt_run_id}') '''

                    audit_cur.execute(sql_query)
                    audit_cur.execute("COMMIT")
                audit_cur.execute(f'''DELETE
                    FROM etlaudit.etl_job_status
                    WHERE dbt_job_run_id =
                    '{dbt_run_id}' and job_status = 'DBT_PENDING' ''')
                audit_cur.execute("COMMIT")

            audit_cur.close()
        except Exception as err:
            raise (err)
