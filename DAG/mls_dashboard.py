from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import boto3
from datetime import timedelta, datetime
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
import logging
import psycopg2
from airflow.models import Variable

# Define the default arguments for the DAG
default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2022, 5, 2),
    'provide_context': True,
    'retries': 0
}

datetime_filter = datetime.today() - timedelta(days=1)
datetime_filter_str = datetime_filter.strftime("%Y-%m-%d")
datasets = Variable.get("mls_dashboard", deserialize_json=True)

# Define the DAG
dag = DAG(
    'mls_dashboard',
    default_args=default_args,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


def get_snowflake_info(ssm_client):
    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')
    snf_acc_param = ssm_client.get_parameter(Name='/users/snowflake/account',
                                             WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')
    snf_user_param = ssm_client.get_parameter(Name='/users/snowflake/account/user',
                                              WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')
    snf_key_param = ssm_client.get_parameter(Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value, 'snf_user':
               snf_user_value, 'snf_key': snf_key_value}
    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'MLS'
    if (env_value == 'qa'):
        env_var['database'] = 'QA_AUDIT'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_AUDIT'
    else:
        env_var['database'] = 'DEV_AUDIT'
    if (env_value == 'qa'):
        env_var['database_curated'] = 'QA_TZ'
    elif (env_value == 'prod'):
        env_var['database_curated'] = 'PROD_TZ'
    else:
        env_var['database_curated'] = 'DEV_TZ'
    return env_var


def ssm_get_audit_data(ssm_client):
    rds_host_param = ssm_client.get_parameter(
        Name='/users/governance_rds/endpoint', WithDecryption=True)
    rds_host_value = rds_host_param.get('Parameter').get('Value')

    rds_database_value = 'warehouse'

    rds_user_param = ssm_client.get_parameter(
        Name='/users/governance_rds/user', WithDecryption=True)
    rds_user_value = rds_user_param.get('Parameter').get('Value')

    rds_pw_param = ssm_client.get_parameter(
        Name='/users/governance_rds/password', WithDecryption=True)
    rds_pw_value = rds_pw_param.get('Parameter').get('Value')

    conn_params = {'host': rds_host_value, 'database': rds_database_value,
                   'user': rds_user_value, 'password': rds_pw_value}

    return conn_params


def write_to_snowflake(res_dict):
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': 'public',
              'snowflake_role': 'sysadmin'
              }
    snowflake_cur = SnowflakeCursor(params)
    query = f"""INSERT INTO mls_dashboard(mlsextractid,json_recods,ingested_records,soft_deleted_records,
            records_with_closedate_lessthan_listingdate,records_without_timestamp,records_without_zipcode,records_without_long_lat)
            VALUES {tuple(res_dict)};"""
    snowflake_cur.execute(query)
    snowflake_cur.close()


def get_audit_records(mlsextactid, table):
    session = boto3.session.Session()
    ssm_client = session.client('ssm', region_name='us-east-1')

    audit_conn_params = ssm_get_audit_data(ssm_client)

    # Postgres Connection
    conn_args = dict(
        host=audit_conn_params['host'],
        database=audit_conn_params['database'],
        user=audit_conn_params['user'],
        password=audit_conn_params['password'],
        port='5432')
    conn = psycopg2.connect(**conn_args)
    audit_cur = conn.cursor()

    json_record_query = f"""select recs_inserted  from etlaudit.etl_job_status
                        where schema_name = 'structured' and task_id  = 'sdlf_glue_job_task_{mlsextactid}'
                        order by job_start_ts desc limit 1;"""
    ingested_records_query = f"""select recs_inserted  from etlaudit.etl_job_status
                             where schema_name = 'MLS' and table_name = '{table}'
                             order by job_start_ts desc limit 1;"""
    audit_cur.execute(json_record_query)
    res_audit1 = audit_cur.fetchall()
    audit_cur.execute(ingested_records_query)
    res_audit2 = audit_cur.fetchall()
    conn.close()
    return res_audit1[0][0], res_audit2[0][0]


def get_counts(mlsextactid):
    for dataset in datasets:
        mlsextactid = dataset['dataset']
        table = "raw_"+dataset['table']
        res_list = list()
        res_list.append(mlsextactid)
        count1, count2 = get_audit_records(mlsextactid, table)
        res_list.append(count1)
        res_list.append(count2)
        if mlsextactid == 'rds':
            mlsextactid = 'rdds'
        elif mlsextactid == 'rdr':
            mlsextactid = 'rddr'
        soft_deleted_query = f"""select count(*) from CURATED_MASTER_MLS_STANDARDIZE_DATA
        where AS_OF_DT_HR = '{datetime_filter_str}'::date and mlsextractid = '{mlsextactid}';"""

        closedate_query = f"""select count(*) from CURATED_MASTER_MLS_STANDARDIZE_DATA
        where mlsextractid = '{mlsextactid}' and closedate < LISTINGCONTRACTDATE and AS_OF_DT_HR = '{datetime_filter_str}'::date;"""

        without_timestamp_query = f"""select count(*) from CURATED_MASTER_MLS_DATA
        where mlsextractid = '{mlsextactid}' and BRIDGEMODIFICATIONTIMESTAMP is NULL and AS_OF_DT_HR = '{datetime_filter_str}'::date;"""

        postalcode_query = f"""select count(*) from CURATED_MASTER_MLS_STANDARDIZE_DATA
        where mlsextractid = '{mlsextactid}' and REASON_OF_DELETED ilike 'Postalcode Not Valid' and AS_OF_DT_HR = '{datetime_filter_str}'::date;"""

        lat_long_query = f"""select count(*) from CURATED_MASTER_MLS_STANDARDIZE_DATA
        where REASON_OF_DELETED ilike 'Longitude and latitude are outside region' and mlsextractid = '{mlsextactid}' and AS_OF_DT_HR = '{datetime_filter_str}'::date;"""

        session = boto3.session.Session()
        client = session.client('ssm', region_name='us-east-1')
        sf_secret = get_snowflake_info(client)
        params = {'snowflake_user': sf_secret['snf_user'],
                  'password': sf_secret['snf_key'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database_curated'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': 'sysadmin'
                  }
        snowflake_cur = SnowflakeCursor(params)
        task_id = 'mls_dashboard'
        s = snowflake_audit()
        s.start_audit(snowflake_cur, "mls_dashboard",
                      sf_secret['schema'], dag.dag_id, task_id)

        snowflake_cur.execute(soft_deleted_query)
        res1 = snowflake_cur.fetchall()
        res_list.append(res1[0][0])
        snowflake_cur.execute(closedate_query)
        res2 = snowflake_cur.fetchall()
        res_list.append(res2[0][0])
        snowflake_cur.execute(without_timestamp_query)
        res3 = snowflake_cur.fetchall()
        res_list.append(res3[0][0])
        snowflake_cur.execute(postalcode_query)
        res4 = snowflake_cur.fetchall()
        res_list.append(res4[0][0])
        snowflake_cur.execute(lat_long_query)
        res5 = snowflake_cur.fetchall()
        res_list.append(res5[0][0])
        s.end_success_audit(res5)
        snowflake_cur.close()
        write_to_snowflake(res_list)


mls_dashboard = PythonOperator(
    task_id='get_counts',
    python_callable=get_counts,
    op_kwargs={"mlsextactid": "mads"},
    dag=dag
)

mls_dashboard
