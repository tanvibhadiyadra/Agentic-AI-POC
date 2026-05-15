from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import boto3
import logging
from datetime import timedelta
from custom.common.email_alert import email_alert
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable

# DAG default arguments
default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

# Initializing DAG
dag = DAG(
    'taskeasy_dag',
    default_args=default_args,
    catchup=False,
    schedule_interval='@daily',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


# get the snowflake authentication information
def get_snowflake_info():
    logging.info('Getting env info')
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')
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

    if (env_value == 'prod'):
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'

    env_var['schema'] = 'TASKEASY'
    env_var['stage'] = 'STG_TASKEASY_DNA'

    if (env_value == 'qa'):
        env_var['database'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_TZ'
    else:
        env_var['database'] = 'DEV_TZ'

    params = {'snowflake_user': env_var['snf_user'],
              'password': env_var['snf_key'],
              'account': env_var['snf_account'],
              'warehouse': env_var['warehouse'],
              'database': env_var['database'],
              'schema': env_var['schema'],
              'snowflake_role': f"svc_{env_value}_etl_role",
              'stage': env_var['stage'],
              'env': env_var['env']
              }

    return params


def copy_taskeasy_weeklyreport():
    params = get_snowflake_info()
    s = snowflake_audit()
    try:
        task_id = 'copy_to_taskeasy_weeklyreport'
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'TASKEASY', params['schema'],
                      dag.dag_id, task_id)

        # insert new data into  TASKEASY table
        sql = (
            "copy into " + params['database'] + "." + params['schema'] +
            ".WEEKLYREPORT from (select $1 ," +
            "$2 ,$3 ,$4 ,$5 ,$6 ,to_date($7,'MON DD, YYYY') ," +
            "to_date($8,'MON DD, YYYY') ,to_date($9,'MON DD, YYYY') ," +
            "$10 ,$11 ,$12 ,$14 ,$15 ,$16 ,$17 ,Replace($18,'_','') ," +
            "current_date(),to_date(Right($18,8)::varchar,'YYYYMMDD') ,$13" +
            " from @" + params['database'] + "." + params['schema'] +
            "."+params['stage'] + "/newfiles/ " +
            ") FILE_FORMAT = ( FORMAT_NAME =" + params['database'] + "." +
            params['schema'] + ".TASKEASY_DATA_FORMAT);"
        )
        snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()
        logging.info(res)
        s.end_success_audit(res)
        snowflake_cur.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


def check_new_comm_files(bucket_name):

    try:
        s3_client = boto3.client("s3")
        response = s3_client.list_objects_v2(Bucket=bucket_name,
                                             Prefix='taskeasy/commission/',
                                             Delimiter="/")

        s3_files = response.get("Contents")
        print(s3_files)
        if s3_files:
            s3_files = list(obj["Key"] for obj in s3_files)
            print(s3_files)
            s3_files = [x.split('/')[-1] for x in s3_files]
            s3_files = sorted(s3_files)
        return s3_files

    except Exception as err:
        logging.info(err)
        raise (err)


def move_archive_files(bucket_name, s3_file):

    original_key = 'taskeasy/commission/'+s3_file
    archive_key = 'taskeasy/commission/archive/'+s3_file

    try:
        s3_client = boto3.client("s3")
        s3_client.copy_object(Bucket=bucket_name,
                              CopySource={'Bucket': bucket_name,
                                          'Key': original_key},
                              Key=archive_key)
        logging.info(f'copying file {original_key} to {archive_key}')

        s3_client.delete_object(Bucket=bucket_name, Key=original_key)
        logging.info(f'deleting file {original_key}')
        return None

    except Exception as err:
        logging.info(err)
        raise (err)


def copy_taskeasy_commission():
    params = get_snowflake_info()
    env = params['env']
    bucket_name = 'datalake-data-and-analytics-'+env+'-invh'
    s = snowflake_audit()
    task_id = 'copy_to_taskeasy_commission'
    snowflake_cur = SnowflakeCursor(params)
    s.start_audit(snowflake_cur, 'TASKEASY', params['schema'],
                  dag.dag_id, task_id)
    new_comm_files = check_new_comm_files(bucket_name)

    try:
        if new_comm_files:

            for f in new_comm_files:

                # truncate commission table
                truncate_sql = """
                truncate {db}.{sch}.COMMISSION;
                """.format(db=params['database'], sch=params['schema'])
                logging.info(truncate_sql)
                snowflake_cur.execute(truncate_sql)

                # copy into commission table
                copy_sql = """
                copy into {db}.{sch}.COMMISSION from (select $1 ,
                $2 ,to_date($3,'MON DD, YYYY') ,$4 ,$5 ,$6 ,$7,$8,
                try_to_timestamp($9::varchar, 'MM/DD/YYYY HH12:MI:SS AM'),
                $10, $11 from '@{db}.{sch}.{stg}/commission/{f}')
                FILE_FORMAT = ( FORMAT_NAME = {db}.{sch}.TASKEASY_DATA_FORMAT)
                ;
                """.format(f=f, db=params['database'],
                           sch=params['schema'],
                           stg=params['stage'])
                logging.info(copy_sql)
                snowflake_cur.execute(copy_sql)

                # move files to archive folder
                move_archive_files(bucket_name, f)

            res = snowflake_cur.fetchall()
            logging.info(res)
            s.end_success_audit(res)
            snowflake_cur.close()

            return None

        else:
            pass
            return None

    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


# To trigger glue job
taskeasy_data_load = GlueJobOperator(
    task_id='taskeasy_data_load',
    job_name="datalake-taskeasy-{}-invh".format(get_snowflake_info()['env']),
    script_args={
        "--TASK_ID": 'taskeasy_data_load_from_sftp_to_s3',
        "--DAG_ID": dag.dag_id,
        "--MIGRATION_DATE": Variable.get("TASKEASY_MIGRATION_DATE")
    },
    dag=dag, on_failure_callback=email_alert
)

start_load = DummyOperator(
    task_id='start_load',
    dag=dag
)

# To trigger copy command function
copy_taskeasy_weeklyreport = PythonOperator(
    task_id='copy_taskeasy_weeklyreport',
    python_callable=copy_taskeasy_weeklyreport,
    dag=dag, on_failure_callback=email_alert
)

# To trigger copy command function
copy_taskeasy_commission = PythonOperator(
    task_id='copy_taskeasy_commission',
    python_callable=copy_taskeasy_commission,
    dag=dag, on_failure_callback=email_alert
)

end_load = DummyOperator(
    task_id='end_load',
    dag=dag
)

start_load >> taskeasy_data_load
taskeasy_data_load >> [copy_taskeasy_weeklyreport, copy_taskeasy_commission]
[copy_taskeasy_weeklyreport, copy_taskeasy_commission] >> end_load
