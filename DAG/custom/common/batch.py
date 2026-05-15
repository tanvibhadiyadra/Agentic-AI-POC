from custom.common.snowflake_utility import SnowflakeCursor
import datetime as dt
from datetime import datetime
from custom.common.aws_utility import aws_utility


ssm_client = aws_utility.create_client('ssm')
env = aws_utility.get_param_value(ssm_client, 'env')
snf_role = 'SYSADMIN'
snf_db = f'{env}_RZ'
snf_schema = 'BATCH'


def new_batch(src: str, start_timestamp: dt.datetime = None, end_timestamp: dt.datetime = None, window: int = 1):
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': ssm_params.get('/users/snowflake/account/warehouse'),
              'database': snf_db,
              'schema': snf_schema,
              'snowflake_role': snf_role
              }
    cur = SnowflakeCursor(params)

    if start_timestamp is not None and end_timestamp is not None:
        sql = "CALL {}_RZ.BATCH.INSERT_NEW_BATCH('{}', '{}', '{}');".format(env, src, start_timestamp, end_timestamp)
        cur.execute(sql)
        batch_id = str(cur.fetchone()[0])
        cur.close()
        return {'batch_id': batch_id, 'start_timestamp': start_timestamp, 'end_timestamp': end_timestamp}

    else:
        if start_timestamp is not None and end_timestamp is None:
            start_window = start_timestamp
            end_window = datetime.strptime(start_window, '%Y-%m-%d %H:%M:%S') + dt.timedelta(days=window)
        elif start_timestamp is None and end_timestamp is not None:
            end_window = end_timestamp
            start_window = datetime.strptime(end_window, '%Y-%m-%d %H:%M:%S') - dt.timedelta(days=window)
        else:
            get_batch_sql = "CALL {}_RZ.BATCH.GET_LAST_BATCH_INFO('{}');".format(env, src)
            cur.execute(get_batch_sql)
            batch_info = cur.fetchall()
            start_window = batch_info[0][3]
            end_window = start_window + dt.timedelta(days=window)

        sql = "CALL {}_RZ.BATCH.INSERT_NEW_BATCH('{}', '{}', '{}');".format(env, src, start_window, end_window)
        cur.execute(sql)
        batch_id = str(cur.fetchone()[0])
        cur.close()
        return {'batch_id': batch_id, 'start_timestamp': start_window, 'end_timestamp': end_window}
