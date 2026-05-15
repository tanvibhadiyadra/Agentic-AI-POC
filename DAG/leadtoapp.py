from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.email_alert import email_alert, email_on_success
from custom.common.aws_utility import aws_utility
import logging
from airflow.models import Variable
from custom.common.snowflake_utility import SnowflakeCursor


default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2024, 1, 12),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'lpm-leadtoapp-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    on_failure_callback=email_alert,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=300),
    on_success_callback=email_on_success
)


def drop_leadtoapp_intermediate_tables():
    try:
        ssm_client = aws_utility.create_client('ssm')
        env = Variable.get("env")

        ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
        params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
                  'account': ssm_params.get('/users/snowflake/account'),
                  'warehouse': 'AWS_WH',
                  'database': f'{env}_CZ',
                  'schema': 'LPM_MAIN',
                  'snowflake_role': 'SYSADMIN'
                  }
        sf_cursor = SnowflakeCursor(params)

        logging.info("Snowflake Cursor Created")
        logging.info("Dropping Intermediate Tables...")
        sf_cursor.execute(f"DROP TABLE IF EXISTS {env}_CZ.LPM_MAIN.LEADTOAPP_HOUSEHOLD_CLEAN;")
        sf_cursor.execute(f"DROP TABLE IF EXISTS {env}_CZ.LPM_MAIN.LEADTOAPP_HOUSEHOLD_CLUSTER;")
        sf_cursor.execute(f"DROP TABLE IF EXISTS {env}_CZ.LPM_MAIN.LEADTOAPP_HOUSEHOLD_CONTACT_CLUSTER;")
        sf_cursor.execute(f"DROP TABLE IF EXISTS {env}_CZ.LPM_MAIN.LEADTOAPP_HOUSEHOLD_CONTACTS;")
        sf_cursor.execute(f"DROP TABLE IF EXISTS {env}_CZ.LPM_MAIN.LEADTOAPP_HOUSEHOLD_LEAD_MERGE;")
        sf_cursor.execute(f"DROP TABLE IF EXISTS {env}_CZ.LPM_MAIN.LEADTOAPP_LEADS_CLEAN;")
        logging.info("Dropped Intermediate Tables...")
    except Exception as err:
        logging.info(err)
        raise err


drop_leadtoapp_intermediate_tables = PythonOperator(
    task_id='drop_leadtoapp_intermediate_tables',
    python_callable=drop_leadtoapp_intermediate_tables,
    provide_context=True,
    dag=dag
)

run_dbt_task = DBTOperator(
    task_id='leadtoapp_dbt_job',
    job_name=f"leadtoapp-{Variable.get('env')}-invh",
    timeout=16200,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:leadtoapp'''
    ],
    dag=dag
)


drop_leadtoapp_intermediate_tables >> run_dbt_task
