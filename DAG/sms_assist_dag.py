#########################################################################
# The Airflow DAG is used to orchestrate the SMS ASSIST GLUE JOB
# DAG is Scheduled daily and triggers the glue job
# After glue job finished, the DAG compares new data with Snowlake Table
# The Data which are new will be lodaed into Snowflake Table.
#########################################################################
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from datetime import timedelta
import json
from airflow.models import Variable
from custom.common.email_alert import email_alert
import pendulum
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2022, 3, 3, tz="America/Chicago"),
    'provide_context': True,
    'retries': 1,
}

dag = DAG(
    'sms_assist_dag',
    default_args=default_args,
    catchup=False,
    schedule_interval="30 02 * * *",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=240),
    on_failure_callback=email_alert
)


def get_snowflake_info():
    logging.info('Getting env info')

    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')

    env_value = Variable.get('env')

    snf_acc_param = ssm_client.get_parameter(
        Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    snf_user_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')

    snf_key_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}
    env_var['schema'] = 'SMS_ASSIST'
    env_var['role'] = f"svc_{env_value}_etl_role"
    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
        env_var['database_tz'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
        env_var['database_tz'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_RZ'
        env_var['database_tz'] = 'DEV_TZ'

    params = {'snowflake_user': env_var['snf_user'],
              'password': env_var['snf_key'],
              'account': env_var['snf_account'],
              'warehouse': env_var['warehouse'],
              'database': env_var['database'],
              'schema': env_var['schema'],
              'snowflake_role': env_var['role']
              }

    return params, env_value


def load_sms_assist(tablename, loadmode, key_column):

    snf_schema = 'SMS_ASSIST'
    snf_staging_schema = 'SMS_ASSIST_STAGING'
    fileformat = 'SMS_ASSIST_DATA_FORMAT'
    p = get_snowflake_info()
    params = p[0]
    env = p[1]
    sf_integration_region = '@' + env + '_RZ.SMS_ASSIST.STG_SMS_ASSIST_DNA'
    s = snowflake_audit()

    try:
        cur = SnowflakeCursor(params)
        # Start Audit
        s.start_audit(cur, 'SMS_ASSIST', snf_schema,
                      dag.dag_id, 'load_sms_assist')
        # If Load method is Truncate
        if loadmode == 'truncate':
            truncate_sql = "truncate table " + env + \
                "_RZ." + snf_schema + "." + tablename
            cur.execute(truncate_sql)
            logging.info('Data truncated in Snowflake')
            sql1 = "copy into " + env + "_RZ." + snf_schema + "." \
                + tablename + " FROM " + sf_integration_region + \
                "/" + tablename + "/ file_format = (format_name =" + env + \
                "_RZ." + snf_schema + "." + fileformat + ");"
            cur.execute(sql1)
            logging.info('Data loaded to Snowflake')
            res = cur.fetchall()
            logging.info(res)
            s.end_success_audit(res)
            cur.close()
        # If Load method is merge
        elif loadmode == 'merge':
            col_sql = "SELECT LISTAGG(COLUMN_NAME,',')" \
                "WITHIN GROUP(ORDER BY ORDINAL_POSITION) FROM "\
                + env + "_RZ.INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA='" \
                + snf_schema.upper() + "' AND TABLE_NAME= '"\
                + tablename.upper() + "';"
            cur.execute(col_sql)
            logging.info('Column names retrieved from Snowflake')
            column_names = cur.fetch_single_element()
            logging.info(column_names)
            truncate_sql = 'TRUNCATE TABLE ' + env + "_RZ." + \
                snf_staging_schema + '.stg_' + tablename + ';'
            cur.execute(truncate_sql)
            sql1 = "copy into " + env + "_RZ." + snf_staging_schema + "."\
                "stg_" + tablename + " FROM " + sf_integration_region + \
                "/" + tablename + "/ file_format = (format_name =" + env + \
                "_RZ." + snf_schema + "." + fileformat + ");"
            logging.info(sql1)
            cur.execute(sql1)
            column_names_list = column_names.split(',')
            logging.info(column_names_list)
            for index, colname in enumerate(column_names_list):
                if colname.islower():
                    column_names_list[index] = '\"'+colname+'\"'
                    column_names = column_names.replace(
                        colname, '\"' + colname + '\"')

            merge_query_1 = 'MERGE INTO ' + env + "_RZ." + snf_schema + "."\
                + tablename + \
                ' dst USING ' + env + "_RZ." + snf_staging_schema + \
                '.stg_' + tablename + ' srs \nON ('

            if "," in key_column:
                keys = key_column.split(',')
                merge_query_2 = ''
                for key in keys:
                    if len(merge_query_2) > 0:
                        merge_query_2 = merge_query_2 + ' AND ' + 'dst.'\
                            + key + '=srs.' + key
                    else:
                        merge_query_2 = 'dst.' + key + '=srs.' + key
            else:
                merge_query_2 = 'dst.' + key_column + '=srs.' + key_column

            merge_query_3 = ') \nWHEN MATCHED THEN \nUPDATE SET '
            merge_query_4 = '\nWHEN NOT MATCHED THEN \nINSERT (' + \
                column_names + ')\nVALUES ('
            merge_query_5 = ''
            for x in column_names_list:
                merge_query_3 = merge_query_3+'dst.' + x + '=srs.' + x + ', '
                merge_query_5 = merge_query_5 + 'srs.' + x + ', '
            merge_query = merge_query_1+merge_query_2 + \
                merge_query_3[:-2]+merge_query_4+merge_query_5[:-2]+")"
            logging.info(merge_query)
            cur.execute(merge_query)
            res = cur.fetchall()
            logging.info(res)
            s.end_success_audit(res)
            logging.info('Merge Process completed')
            cur.close()

    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise err


def load_sms_asssist_to_snowflake(**kwargs):

    tablename = kwargs['tablename']
    loadmode = kwargs['loadmode']
    key_column = kwargs['key_column']

    load_sms_assist(tablename, loadmode, key_column)


start_load = DummyOperator(
    task_id='start_load',
    dag=dag
)

end_load = DummyOperator(
    task_id='end_load',
    dag=dag
)
previous_batch = start_load
file_list_str = Variable.get("sms_assist_tables_list")
file_list = json.loads(file_list_str)
batch_size = 6
batches = [file_list[i:i + batch_size] for i in range(0, len(file_list), batch_size)]
# Based on load method the data is ingested to snowflake
for batch_index, batch in enumerate(batches):
    with TaskGroup(group_id=f'batch_{batch_index + 1}', dag=dag) as batch_group:
        for x in batch:
            loadmode = x['loadmode']
            tablename = x['tablename']
            key_column = x['key_column']

            if loadmode == 'merge':
                glue_task = GlueJobOperator(
                    task_id=f'glue_task_{tablename}',
                    job_name=(
                            "datalake-sms-db-extract-" + Variable.get('env') + "-invh"
                    ),
                    script_args={
                        "--TASK_ID": f'glue_task_{tablename}',
                        "--DAG_ID": dag.dag_id,
                        "--tablename": tablename,
                        "--loadmode": loadmode,
                        "--key_column": key_column,
                        "--merge_date_column1": x['merge_date_column1'],
                        "--merge_date_column2": x['merge_date_column2']
                    },
                    dag=dag,
                    on_failure_callback=email_alert
                )
            elif loadmode == 'truncate':
                glue_task = GlueJobOperator(
                    task_id=f'glue_task_{tablename}',
                    job_name=(
                            "datalake-sms-db-extract-" + Variable.get('env') + "-invh"
                    ),
                    script_args={
                        "--TASK_ID": f'glue_task_{tablename}',
                        "--DAG_ID": dag.dag_id,
                        "--tablename": tablename,
                        "--loadmode": loadmode,
                        "--key_column": key_column
                    },
                    dag=dag,
                    on_failure_callback=email_alert
                )

            snowflake_task = PythonOperator(
                task_id=f'snowflake_{tablename}',
                python_callable=load_sms_asssist_to_snowflake,
                op_kwargs={
                    'tablename': tablename,
                    'loadmode': loadmode,
                    'key_column': key_column
                },
                dag=dag,
                on_failure_callback=email_alert
            )

            glue_task >> snowflake_task

    # Ensure the current batch starts only after the previous batch completes
    previous_batch >> batch_group
    previous_batch = batch_group

# Ensure all tasks complete before ending the DAG
previous_batch >> end_load
