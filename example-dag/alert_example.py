from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.email_alert import email_alert
from custom.common.email_alert import email_on_success
# from functools import partial


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,  # This has to be passed for email alert to work as expected
}


dag = DAG(
    'email-alert-example',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
)


def fail_dummy():
    a = 2/0
    return a


dag_fail = PythonOperator(
    task_id='dag_fail_task',
    python_callable=fail_dummy,
    provide_context=True,
    retries=0,
    dag=dag,
    on_failure_callback=email_alert,
    # DAG level failure alert callback
    on_success_callback=email_on_success
)

glue_job_task = GlueJobOperator(
    task_id='test_glue_job',
    job_name='test',  # No such job is available
    script_args=None,
    dag=dag,
    retries=0,
    on_failure_callback=email_alert,
    # DAG level failure alert callback
    on_success_callback=email_on_success
)

dag_fail
glue_job_task

# recipients = ['raju.earlapally@invitationhomes.com','suresh.gajji@invitationhomes.com']
# # Create partial functions with fixed arguments
# email_alert_callback = partial(email_alert, recipients=recipients)
# email_on_success_callback = partial(email_on_success, recipients=recipients)
