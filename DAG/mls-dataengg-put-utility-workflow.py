from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.email_alert import email_alert
from airflow.operators.dummy_operator import DummyOperator
from datetime import timedelta
from airflow.models import Variable

default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'mls-dataengg-put-utility-workflow',
    default_args=default_args,
    catchup=False,
    dagrun_timeout=timedelta(minutes=60),
    max_active_runs=1,
    params={"p_dynamo_table": 'NA',
            "p_fq_data_file": 'NA'},
    on_failure_callback=email_alert
)

start = DummyOperator(task_id='Begin_execution', dag=dag)

end = DummyOperator(task_id='stop_execution', dag=dag)

mls_utility_glue_job_task_put_utility = GlueJobOperator(
    task_id='mls_utility_glue_job_task_put_utility',
    job_name=f"datalake-mls-dynamodb-put-utility-{Variable.get('env')}-invh",
    script_args={"enable-glue-datacatalog": 'True',
                 "--job-bookmark-option": 'job-bookmark-disable',
                 "--enable-metrics": 'True',
                 "--p_fq_data_file":
                 '{{ dag_run.conf["p_fq_data_file"] if dag_run else "NA" }}',
                 "--p_dynamo_table_name":
                 '{{dag_run.conf["p_dynamo_table"] if dag_run else "NA"}}',
                 "--additional-python-modules": 'awswrangler==2.4.0'},
    dag=dag, on_failure_callback=email_alert)

start >> mls_utility_glue_job_task_put_utility >> end
