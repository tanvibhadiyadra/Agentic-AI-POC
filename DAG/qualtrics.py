from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.batch import new_batch
import json
from custom.common.aws_utility import aws_utility
from alert_modules.alert_tickets import Alert
from airflow.models import Variable
from custom.common.email_alert import email_alert
from custom.common.snowflake_utility import SnowflakeCursor

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2023, 8, 16),
    'provide_context': True,
    'retries': 0
}

dag = DAG(
    'qualtrics-survey-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 9 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    params={
        'response': '''{
            "id": "Qualtrics Survey Response",
            "start_window": null,
            "end_window": null,
            "window": 1
        }''',
        'email': '''{
            "id": "Qualtrics Email Distribution",
            "start_window": null,
            "end_window": null,
            "window": 1
        }''',
        'sms': '''{
            "id": "Qualtrics SMS Distribution",
            "start_window": null,
            "end_window": null,
            "window": 1
        }'''
    }
)


# def initialize_environment():
def get_snowflake_cursor():
    env = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    snf_role = f"svc_{env}_etl_role"
    snf_db = f'{env}_RZ'
    if env == 'prod':
        snf_warehouse = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        snf_warehouse = 'SVC_ETL_S_WAREHOUSE'
    snf_schema = 'QUALTRICS'
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client,
                                                    '/users/snowflake/')
    params = {
        'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
        'account': ssm_params.get('/users/snowflake/account'),
        'warehouse': snf_warehouse,
        'database': snf_db,
        'schema': snf_schema,
        'snowflake_role': snf_role
    }
    return SnowflakeCursor(params)


def start_batch(batch_key, **kwargs):
    info = {
        "response": "Qualtrics Survey Response",
        "email": "Qualtrics Email Distribution",
        "sms": "Qualtrics SMS Distribution"
    }
    batch_info = kwargs['dag_run'].conf.get(batch_key)
    if batch_info is None:
        batch = new_batch(info.get(batch_key))
        kwargs['ti'].xcom_push(key=info.get(batch_key),
                               value=batch.get('batch_id'))
    else:
        batch_info = json.loads(batch_info)
        batch = new_batch(batch_info.get('id'), batch_info.get('start_window'),
                          batch_info.get('end_window'),
                          batch_info.get('window'))
        kwargs['ti'].xcom_push(key=batch_info.get('id'),
                               value=batch.get('batch_id'))
    kwargs['ti'].xcom_push(
        key='start_window',
        value=str(
            datetime.strptime(
                str(batch.get('start_timestamp')), '%Y-%m-%d %H:%M:%S'
            ).strftime('%Y-%m-%dT%H:%M:%SZ')
        )
    )

    kwargs['ti'].xcom_push(
        key='end_window',
        value=str(
            datetime.strptime(
                str(batch.get('end_timestamp')), '%Y-%m-%d %H:%M:%S'
            ).strftime('%Y-%m-%dT%H:%M:%SZ')
        )
    )


# def gen_dbt_cmd(**kwargs):
#     sr_batch_id = kwargs['ti'].xcom_pull(key="survey response", task_ids="start_survey_response_batch")
#     ed_batch_id = kwargs['ti'].xcom_pull(key="Qualtrics Email Distribution", task_ids="start_email_distribution_batch")
#     sd_batch_id = kwargs['ti'].xcom_pull(key="Qualtrics SMS Distribution", task_ids="start_sms_distribution_batch")
#     dbt_cmd = 'dbt run --select tag:qualtrics --vars "{survey_response_batch_id: ' + sr_batch_id + ', email_batch_id: ' + ed_batch_id + ', sms_batch_id: ' + sd_batch_id + '}"'
#     kwargs['ti'].xcom_push(key='dbt_cmd', value=dbt_cmd)


def load_survey_response():
    sr_cur = get_snowflake_cursor()
    # s.start_audit(sr_cur, "SURVEY_RESPONSE", "QUALTRICS", "qualtrics-survey-workflow", "load_survey_response")
    survey_response_sql = f"USE {Variable.get('env')}_RZ.QUALTRICS;"
    sr_cur.execute(survey_response_sql)
    survey_response_sql = """COPY into SURVEY_RESPONSE
    from @STG_QUALTRICS/survey_response/
    FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');"""
    sr_cur.execute(survey_response_sql)
    # res = sr_cur.fetchall()
    # s.end_success_audit(res)
    sr_cur.close()


def load_email_distribution():
    ed_cur = get_snowflake_cursor()
    email_sql = f"USE {Variable.get('env')}_RZ.QUALTRICS;"
    ed_cur.execute(email_sql)
    email_sql = """COPY into EMAIL_DISTRIBUTION
    from @STG_QUALTRICS/email-distribution/
    FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');"""
    ed_cur.execute(email_sql)
    ed_cur.close()


def load_sms_distribution():
    sd_cur = get_snowflake_cursor()
    sms_sql = f"USE {Variable.get('env')}_RZ.QUALTRICS;"
    sd_cur.execute(sms_sql)
    sms_sql = """COPY into SMS_DISTRIBUTION
    from @STG_QUALTRICS/sms-distribution
    FILE_FORMAT = (FORMAT_NAME = 'PIPE_DELIMITED_CSV');"""
    sd_cur.execute(sms_sql)
    sd_cur.close()


start_survey_response_batch = PythonOperator(
    task_id='start_survey_response_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'response'},
    provide_context=True,
    dag=dag
)

survey_response_glue_job = GlueJobOperator(
    task_id='survey_response_glue_job',
    job_name=f'qualtrics-survey-response-s3-ingestion-{Variable.get("env")}-invh',
    script_location=f's3://datalake-jobs-code-{Variable.get("env")}-us-east-1-763084030621-invh/dna-datalake-glue/qualtrics/survey_response.py',
    script_args={
        "--TASK_ID": 'survey_response_glue_job',
        "--DAG_ID": dag.dag_id,
        "--START_DATE": "{{ti.xcom_pull(key='start_window', task_ids='start_survey_response_batch')}}",
        "--END_DATE": "{{ti.xcom_pull(key='end_window', task_ids='start_survey_response_batch') }}",
        "--BATCH_ID": "{{ ti.xcom_pull(key='Qualtrics Survey Response', task_ids='start_survey_response_batch')}}"
    },
    dag=dag
)

load_survey_response = PythonOperator(
    task_id='load_survey_response',
    python_callable=load_survey_response,
    provide_context=True,
    dag=dag
)


start_email_distribution_batch = PythonOperator(
    task_id='start_email_distribution_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'email'},
    provide_context=True,
    dag=dag
)

# Call the function to create the GlueJobOperator
email_distribution_glue_job = GlueJobOperator(
    task_id='email_distribution_glue_job',
    job_name=f'qualtrics-email-distribution-s3-ingestion-{Variable.get("env")}-invh',
    script_args={
        "--TASK_ID": 'email_distribution_glue_job',
        "--DAG_ID": dag.dag_id,
        "--START_DATE": "{{ti.xcom_pull(key='start_window', task_ids='start_email_distribution_batch')}}",
        "--END_DATE": "{{ti.xcom_pull(key='end_window', task_ids='start_email_distribution_batch')}}",
        "--BATCH_ID": "{{ti.xcom_pull(key='Qualtrics Email Distribution', task_ids='start_email_distribution_batch')}}"
    },
    dag=dag
)

load_email_distribution = PythonOperator(
    task_id='load_email_distribution',
    python_callable=load_email_distribution,
    provide_context=True,
    dag=dag
)

start_sms_distribution_batch = PythonOperator(
    task_id='start_sms_distribution_batch',
    python_callable=start_batch,
    op_kwargs={'batch_key': 'sms'},
    provide_context=True,
    dag=dag
)

# Call the function to create the GlueJobOperator
sms_distribution_glue_job = GlueJobOperator(
    task_id='sms_distribution_glue_job',
    job_name=f'qualtrics-sms-distribution-s3-ingestion-{Variable.get("env")}-invh',
    script_args={
        "--TASK_ID": 'sms_distribution_glue_job',
        "--DAG_ID": dag.dag_id,
        "--start_date": "{{ti.xcom_pull(key='start_window', task_ids='start_sms_distribution_batch')}}",
        "--end_date": "{{ti.xcom_pull(key='end_window', task_ids='start_sms_distribution_batch')}}",
        "--BATCH_ID": "{{ti.xcom_pull(key='Qualtrics SMS Distribution', task_ids='start_sms_distribution_batch')}}"
    },
    dag=dag
)

load_sms_distribution = PythonOperator(
    task_id='load_sms_distribution',
    python_callable=load_sms_distribution,
    provide_context=True,
    dag=dag
)


# Call the function to create the DBTOperator
run_dbt_task = DBTOperator(
    task_id='les_dbt_job',
    job_name=f'les-job-{Variable.get("env")}',
    timeout=5400,
    check_interval=120,
    steps_override=[
        '''dbt run --select tag:qualtrics --vars '{"survey_response_batch_id":
        "{{ ti.xcom_pull(key="Qualtrics Survey Response",
        task_ids="start_survey_response_batch") }}",
        "email_batch_id": "{{ ti.xcom_pull(key="Qualtrics Email Distribution",
        task_ids="start_email_distribution_batch") }}",
        "sms_batch_id": "{{ ti.xcom_pull(key="Qualtrics SMS Distribution",
        task_ids="start_sms_distribution_batch") }}" }' '''
    ],
    dag=dag
)

dag_details = PythonOperator(
    task_id='adding_dag_details',
    python_callable=Alert.add_dag_details,
    op_kwargs={"dag_id": dag.dag_id,
               "response_batch_id":
               "{{ ti.xcom_pull(key='Qualtrics Survey Response',"
               "task_ids='start_survey_response_batch') }}",
               "sms_batch_id":
               "{{ ti.xcom_pull(key='Qualtrics SMS Distribution',"
               "task_ids='start_sms_distribution_batch') }}",
               "email_batch_id":
               "{{ ti.xcom_pull(key='Qualtrics Email Distribution',"
               "task_ids='start_email_distribution_batch') }}"
               },
    provide_context=True,
    dag=dag
)

run_cz_qualtrics_workflow = TriggerDagRunOperator(
    task_id="cz_qualtrics_workflow",
    trigger_dag_id="cz-qualtrics-workflow",
    conf={
        "survey_response_batch_id":
        "{{ ti.xcom_pull(key='Qualtrics Survey Response',"
        "task_ids='start_survey_response_batch') }}",
        "email_batch_id": "{{ ti.xcom_pull(key='Qualtrics SMS Distribution',"
        "task_ids='start_sms_distribution_batch') }}",
        "sms_batch_id": "{{ ti.xcom_pull(key='Qualtrics Email Distribution',"
        "task_ids='start_email_distribution_batch') }}"
    },
    dag=dag,
)

start_survey_response_batch >> survey_response_glue_job >> load_survey_response
start_email_distribution_batch >> email_distribution_glue_job >> load_email_distribution
start_sms_distribution_batch >> sms_distribution_glue_job >> load_sms_distribution
[load_survey_response, load_email_distribution, load_sms_distribution] >> run_dbt_task
run_dbt_task >> run_cz_qualtrics_workflow >> dag_details
