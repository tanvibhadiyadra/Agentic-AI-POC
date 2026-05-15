from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
import boto3
from datetime import timedelta
from custom.common.email_alert import email_alert
import logging
from custom.common.snowflake_audit import snowflake_audit

# Define the default arguments for the DAG
default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

# Define the DAG
dag = DAG(
    'delete_file_in_s3_parameter',
    default_args=default_args,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert,
    params={"p_s3_bucket": 'NA',
            "p_s3_subfolder": 'NA'},
)


# Function to delete file in s3  folder
def delete_file_in_s3_task(bucket_name, subfolder, **kwargs):

    try:

        if (bucket_name != 'NA') and (subfolder != 'NA'):
            s = snowflake_audit()
            audit_param = str(bucket_name)+str(subfolder)
            s.start_s3_audit('delete_file_in_s3_parameter', audit_param,
                             dag.dag_id, 'delete_file_in_s3_task')
            s3 = boto3.client('s3')
            response = s3.list_objects_v2(Bucket=bucket_name, Prefix=subfolder)
            files_in_folder = response["Contents"]
            for f in files_in_folder:
                response = s3.delete_object(
                    Bucket=bucket_name, Key=f["Key"])
            s.s3_success_audit(len(files_in_folder))

    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


def get_param_value(ssm_client, name):
    get_param = ssm_client.get_parameter(Name=name, WithDecryption=True)
    return get_param.get('Parameter').get('Value')


def get_env():
    ssm_client = boto3.client('ssm', region_name='us-east-1')
    env = get_param_value(ssm_client, 'env')
    logging.info(env)
    return env


delete_file_in_s3 = PythonOperator(
    task_id='delete_file_in_s3',
    python_callable=delete_file_in_s3_task,
    op_kwargs={'bucket_name': '{{ dag_run.conf["p_s3_bucket"]}}',
               'subfolder': '{{ dag_run.conf["p_s3_subfolder"]}}'
               },
    dag=dag
)

delete_file_in_s3
