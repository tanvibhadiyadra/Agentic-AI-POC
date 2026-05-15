from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
import boto3
import logging
import pandas as pd
import io
from datetime import timedelta
from custom.common.snowflake_audit import snowflake_audit
from custom.common.email_alert import email_alert
from airflow.models import Variable


default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
    'email': 'enterprisedatatechnology@invitationhomes.com',
    'email_on_failure': True}


dag = DAG(
    'ari-utility-dag',
    default_args=default_args,
    catchup=False,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert

)


# get snowflake info
def get_snowflake_info():
    logging.info('Getting env info')
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
    env_value = Variable.get("env")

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
    env_var['schema'] = 'NATIONAL_RTM'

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
              'snowflake_role': 'sysadmin',
              'env': env_var['env']
              }

    return params


def get_account_num(env):
    if env == 'dev':
        account_num = '763084030621'
    elif env == 'qa':
        account_num = '299007251600'
    elif env == 'prod':
        account_num = '872385779608'

    return account_num


def put_data_dynamotable():

    try:
        s = snowflake_audit()
        s.start_s3_audit('ARI_UTILITY', 'NATIONAL_RTM',
                         dag.dag_id, 'put_data_dynamotable')
        env = Variable.get("env")
        account_num = get_account_num(env)

        dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
        s3_bucket = boto3.client('s3', region_name='us-east-1')
        bucket_name = f"datalake-jobs-code-{env}-us-east-1-{account_num}-invh"
        config_file = 'dna-datalake-glue/config/ari-dynamodb-config.csv'
        config_obj = s3_bucket.get_object(
            Bucket=bucket_name,
            Key=config_file
        )
        config_df = pd.read_csv(io.BytesIO(config_obj['Body'].read()), sep=",")
        length = len(config_df.index)

        table = dynamodb.Table('ari-api-config')
        for id in range(0, length):
            table.put_item(Item={
                'pk': config_df['pk'][id],
                'sk': config_df['sk'][id],
                'base_query': config_df['base_query'][id],
                'date_shift': int(config_df['date_shift'][id]),
                'json_format': config_df['json_format'][id],
                'output_prefix': config_df['output_prefix'][id],
                'parent_tag_id': config_df['parent_tag_id'][id],
                'sdlf_ds_id': config_df['sdlf_ds_id'][id],
                'url': config_df['url'][id]
            })
        s.s3_success_audit(length)

    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


load_dynamo_db_table = PythonOperator(
    task_id='load_dynamo_db_table',
    python_callable=put_data_dynamotable,
    dag=dag
)


load_dynamo_db_table
