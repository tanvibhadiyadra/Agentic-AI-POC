import logging
import boto3
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.email_alert import email_on_success

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 4),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'datalake-generalledgerbudget-load',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    params={"budget_year": '2023',
            "S3_folder_name": '2023Budget'},
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)

ssm_client = boto3.client('ssm', region_name='us-east-1')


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

    if env.lower() == 'dev':  # replace with dev values
        env_var['snf_warehouse'] = 'INVH_EDW_SNOWFLAKE'
        env_var['snf_database'] = 'DEV_TZ'
        env_var['snf_schema'] = 'EDW_STAGING'
        env_var['snf_role'] = 'SYSADMIN'
    if env.lower() == 'qa':  # replace with qa values
        env_var['snf_warehouse'] = 'INVH_EDW_SNOWFLAKE'
        env_var['snf_database'] = 'QA_TZ'
        env_var['snf_schema'] = 'EDW_STAGING'
        env_var['snf_role'] = 'SYSADMIN'
    if env.lower() == 'prod':  # replace with prod values
        env_var['snf_warehouse'] = 'INVH_EDW_SNOWFLAKE'
        env_var['snf_database'] = 'PROD_TZ'
        env_var['snf_schema'] = 'EDW_STAGING'
        env_var['snf_role'] = 'SYSADMIN'

    return env_var


def generalledger_data_load(**context):
    print(context["params"]["budget_year"])
    print(context["params"]["S3_folder_name"])

    year = context["params"]["budget_year"]
    S3_folder_name = context["params"]["S3_folder_name"]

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
    snf_database = sf_secret['snf_database']
    snf_schema = sf_secret['snf_schema']

    cur = SnowflakeCursor(params)
    s = snowflake_audit()

    try:

        try:
            s.start_audit(cur, 'GENERALLEDGERSUMMARYBUDGET', snf_schema,
                          dag.dag_id, 'delete_data')
            cur.execute(
                "DELETE FROM " + snf_database + "." + snf_schema + "." +
                "GENERALLEDGERSUMMARYBUDGET WHERE YEAR(PeriodDate) = " +
                year + ";")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

        try:
            s.start_audit(cur, 'GENERALLEDGERSUMMARYBUDGET', snf_schema,
                          dag.dag_id, 'generalledger_data_load')
            cur.execute(
                "COPY INTO " + snf_database + "." + snf_schema + "." +
                "GENERALLEDGERSUMMARYBUDGET FROM @" + snf_database + "." +
                snf_schema + ".STG_EDW_RAWDATA/Budget/" + S3_folder_name +
                "/ FILE_FORMAT = ( FORMAT_NAME = " + snf_database + "." +
                snf_schema + ".COMMA_DELIMITED_FORMAT) FORCE=TRUE")
            res = cur.fetchall()
            s.end_success_audit(res)
        except Exception as err:
            print(err)
            s.end_failure_audit(err)
            raise (err)

            cur.close()
    except Exception as e:
        print(e)


start_extract = DummyOperator(
    task_id='start_extract',
    dag=dag
)

generalledger_data_load = PythonOperator(
    task_id='generalledger_data_load',
    python_callable=generalledger_data_load,
    provide_context=True,
    dag=dag
)

end_extraction = DummyOperator(
    task_id='end_extraction',
    dag=dag
)

# execution flow
start_extract >> generalledger_data_load >> end_extraction
