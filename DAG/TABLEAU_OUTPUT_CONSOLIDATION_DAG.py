from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from datetime import timedelta
from datetime import datetime
from custom.common.email_alert import email_alert
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy import DummyOperator


# DAG default arguments
default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

# Initializing DAG
dag = DAG(
    'tableau_output_consolidation_dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


# get the snowflake authentication information
def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')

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

    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'TABLEAU_OUTPUT_CONSOLIDATION'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
        env_var['stage'] = 'STG_TABLEAU_OUTPUT_DNA'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
        env_var['stage'] = 'STG_TABLEAU_OUTPUT_DNA'
    else:
        env_var['database'] = 'DEV_TZ'
        env_var['stage'] = 'STG_TABLEAU_OUTPUT_DNA'
    return env_var


def snowflake_params():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': 'sysadmin'
              }
    env = sf_secret['env']
    return params, sf_secret, env


# Copy data from s3 to Deposit Accounting table
def copy_to_deposit_accounting():

    s = snowflake_audit()
    try:
        task_id = 'copy_to_deposit_accounting_table_task'
        snowflake_cur = SnowflakeCursor(snowflake_params()[0])
        sf_secret = snowflake_params()[1]
        s.start_audit(snowflake_cur, 'DEPOSIT_ACCOUNTING', sf_secret['schema'],
                      dag.dag_id, task_id)

        # truncate table and
        # insert new data into DEPOSIT_ACCOUNTING Table
        sql1 = ("truncate table " + sf_secret['database'] + "." +
                sf_secret['schema'] + ".DEPOSIT_ACCOUNTING;")
        sql2 = (
            "copy into "+sf_secret['database']+"." + sf_secret['schema'] +
            ".DEPOSIT_ACCOUNTING from @" +
            sf_secret['stage'] + "/deposit_accounting/" +
            "deposit_accounting_tape.csv;"
        )

        snowflake_cur.execute(sql1)
        snowflake_cur.execute(sql2)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


def copy_to_mostrecent_db():

    s = snowflake_audit()
    try:
        task_id = 'copy_to_mostrecent_db_table_task'
        snowflake_cur = SnowflakeCursor(snowflake_params()[0])
        sf_secret = snowflake_params()[1]
        s.start_audit(snowflake_cur, 'MOSTRECENT_SMSTOP20AGED',
                      sf_secret['schema'],
                      dag.dag_id, task_id)
        todaysdate = datetime.now().strftime("%Y-%m-%d")
        sql = (
            "copy into "+sf_secret['database']+"." + sf_secret['schema'] +
            ".MOSTRECENT_SMSTOP20AGED from @" +
            sf_secret['stage'] + "/mostrecent_smstop20/" +
            "sms_top20snapshot_" + todaysdate + ".csv"
        )

        # snowflake_cur.execute(sql1)
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


def copy_to_merged_mostrecent_db():

    s = snowflake_audit()
    try:
        task_id = 'copy_to_merged_mostrecent_db_table_task'
        snowflake_cur = SnowflakeCursor(snowflake_params()[0])
        sf_secret = snowflake_params()[1]
        s.start_audit(snowflake_cur, 'MERGED_MOSTRECENT',
                      sf_secret['schema'],
                      dag.dag_id, task_id)

        sql1 = ("truncate table " + sf_secret['database'] + "." +
                sf_secret['schema'] + ".MERGED_MOSTRECENT;")
        sql2 = (
            "copy into "+sf_secret['database']+"." + sf_secret['schema'] +
            ".MERGED_MOSTRECENT from @" +
            sf_secret['stage'] + "/merged_mostrecent/" +
            "merged_mostrecent" + ".csv"
        )

        snowflake_cur.execute(sql1)
        snowflake_cur.execute(sql2)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


start_load = DummyOperator(
    task_id='start_load',
    dag=dag
)

end_load = DummyOperator(
    task_id='end_load',
    dag=dag
)

deposit_accounting_glue_job_task = GlueJobOperator(
    task_id='deposit_accounting_glue_job_task',
    job_name='datalake-deposit-accounting-ingestion-{}-invh'.format(snowflake_params()[2]),
    script_args={
        "--TASK_ID": 'deposit_accounting_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag,
    on_failure_callback=email_alert
)

copy_to_deposit_accounting_table_task = PythonOperator(
    task_id='copy_to_deposit_accounting_table_task',
    python_callable=copy_to_deposit_accounting,
    dag=dag,
    on_failure_callback=email_alert
)

most_recent_glue_job_task = GlueJobOperator(
    task_id='most_recent_glue_job_task',
    job_name='datalake-mostrecent-smstop20aged-{}-invh'.format(snowflake_params()[2]),
    script_args={
        "--TASK_ID": 'most_recent_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag,
    on_failure_callback=email_alert
)

copy_to_mostrecent_db_table_task = PythonOperator(
    task_id='copy_to_mostrecent_db_table_task',
    python_callable=copy_to_mostrecent_db,
    dag=dag,
    on_failure_callback=email_alert
)

merged_mostrecent_glue_job_task = GlueJobOperator(
    task_id='merged_mostrecent_glue_job_task',
    job_name='datalake-merged-mostrecent-{}-invh'.format(snowflake_params()[2]),
    script_args={
        "--TASK_ID": 'merged_mostrecent_glue_job_task',
        "--DAG_ID": dag.dag_id
    },
    dag=dag,
    on_failure_callback=email_alert
)

copy_to_merged_mostrecent_db_table_task = PythonOperator(
    task_id='copy_to_merged_mostrecent_db_table_task',
    python_callable=copy_to_merged_mostrecent_db,
    dag=dag,
    on_failure_callback=email_alert
)

start_load >> deposit_accounting_glue_job_task
deposit_accounting_glue_job_task >> copy_to_deposit_accounting_table_task
copy_to_deposit_accounting_table_task >> end_load
start_load >> most_recent_glue_job_task
most_recent_glue_job_task >> copy_to_mostrecent_db_table_task >> end_load
start_load >> merged_mostrecent_glue_job_task
merged_mostrecent_glue_job_task >> copy_to_merged_mostrecent_db_table_task
copy_to_merged_mostrecent_db_table_task >> end_load
