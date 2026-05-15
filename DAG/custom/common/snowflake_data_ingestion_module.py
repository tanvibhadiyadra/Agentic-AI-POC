import boto3
import logging
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor


def get_snowflake_info(ssm_client):

    try:
        logging.info('Getting env info')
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
        env_var = {
            'env': env_value, 'snf_account': snf_acc_value,
            'snf_user': snf_user_value, 'snf_key': snf_key_value
        }
        return env_var
    except Exception as err:
        logging.info(err)
        raise (err)


def snowflake_ingestion(
        dag_id, task_id, sql_stmt, snowflake_role, warehouse_name,
        database_name, schema_name, table_name):
    s = snowflake_audit()
    try:
        session = boto3.session.Session()
        client = session.client('ssm', region_name='us-east-1')
        sf_secret = get_snowflake_info(client)
        params = {
            'snowflake_user': sf_secret['snf_user'],
            'password': sf_secret['snf_key'],
            'account': sf_secret['snf_account'],
            'warehouse': warehouse_name,
            'database': database_name,
            'schema': schema_name,
            'snowflake_role': snowflake_role
        }
        cursor = SnowflakeCursor(params)
        s.start_audit(cursor, table_name, schema_name,
                      dag_id, task_id)
        cursor.execute(sql_stmt)
        res = cursor.fetchall()
        s.end_success_audit(res)
        cursor.close()
    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)
