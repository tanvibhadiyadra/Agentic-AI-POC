from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.configuration import conf
from airflow.models import Variable
from datetime import timedelta
from custom.common.email_alert import email_alert, email_on_success
from airflow.utils.trigger_rule import TriggerRule
import pendulum

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 8, 1, tz="America/Chicago"),
    'retries': 0
}

dag = DAG(
    'snowflake_tag_enforcer',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 1,5,9,13,17,21 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)

start_load = DummyOperator(task_id='start_load', dag=dag)
end_load = DummyOperator(task_id='end_load', trigger_rule=TriggerRule.NONE_FAILED, dag=dag)

# Airflow Variables / Configs
env = Variable.get("env")
smtp_host = conf.get('smtp', 'SMTP_HOST')
smtp_port = conf.getint('smtp', 'SMTP_PORT')
smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')

check_sensitive_columns_tag_status = GlueJobOperator(
    task_id="validate_and_attach_tags",
    job_name=f'snowflake-data-classification-{env}-invh',
    script_args={
        '--action': 'validate_and_apply_tags',
        '--smtp_host': str(smtp_host),
        '--smtp_port': str(smtp_port),
        '--smtp_from': str(smtp_from),
        '--smtp_pwd': str(smtp_pwd),
    },
    region_name="us-east-1",
    dag=dag
)

# Task flow
start_load >> check_sensitive_columns_tag_status >> end_load
