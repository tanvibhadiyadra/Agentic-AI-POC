from datetime import timedelta, datetime
import boto3
import logging
from airflow.models import Variable
from custom.common.snowflake_utility import SnowflakeCursor
from jira import JIRA
import json
import pandas as pd
import numpy as np
import uuid
from custom.common.aws_utility import aws_utility


class Alert:

    def get_snowflake_info():

        logging.info("Getting env info")
        ssm_client = aws_utility.create_client('ssm')
        env_value = aws_utility.get_param_value(ssm_client, 'env')
        ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
        snf_acc_value = ssm_params.get('/users/snowflake/account')
        snf_user_value = ssm_params.get('/users/snowflake/account/user')
        env_var = {
            "env": env_value,
            "snf_account": snf_acc_value,
            "snf_user": snf_user_value
        }
        env_var["warehouse"] = "INVH_ANALYTICS_WAREHOUSE"
        env_var["database"] = "QUALITY"

        if env_value == "qa":
            env_var["schema"] = "QA"
        elif env_value == "prod":
            env_var["schema"] = "PROD"
        else:
            env_var["schema"] = "DEV"
        return env_var

    def jira_authenticate():
        session = boto3.session.Session()
        ssm_client = session.client('ssm', region_name='us-east-1')
        try:
            logging.info('Jira authentication process started')
            server = Variable.get("jira_endpoint")
            username = Variable.get("jira_user")
            jira_api_token = ssm_client.get_parameter(Name='/apps/jira/api_token', WithDecryption=True).get('Parameter').get('Value')

            jir = JIRA(basic_auth=(str(username), str(jira_api_token)), options={'server': str(server)})
            print(jir)
            logging.info('Jira authentication successful')
            return jir
        except Exception as e:
            logging.error(f'Jira authentication failed: {str(e)}')
            raise e

    def get_date(date_range_str):
        print("entered get_date function")
        current_date = datetime.now().strftime('%Y-%m-%d')
        try:
            date_range = int(date_range_str)
            date_within_range = (datetime.strptime(current_date, '%Y-%m-%d') - timedelta(days=date_range)).strftime('%Y-%m-%d')
            print(f"printing date - {date_within_range}")
            return date_within_range
        except ValueError:
            logging.error('Error: Invalid date range value provided')
            raise ValueError

    def filter_records(insert_date, alert_type, table_name, batch_id):
        sf_secret = Alert.get_snowflake_info()
        schema = sf_secret["schema"]
        params = {'snowflake_user': sf_secret['snf_user'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': 'sysadmin'
                  }
        try:
            curs = SnowflakeCursor(params)
            if alert_type == 'ERROR_NON_AGGREGATE':
                curs.execute("select batch_id, table_name, cast(insert_timestamp as date) as insert_date, alert_type, summary as failed_quality_checks from quality.{}.alert_table where upper(alert_type) = 'ERROR_NON_AGGREGATE' and cast(insert_timestamp as date) = '{}' and table_name = '{}' and batch_id = '{}' ".format(schema, insert_date, table_name, batch_id))

            elif alert_type == 'ERROR_AGGREGATE':
                curs.execute("select batch_id, table_name, cast(insert_timestamp as date) as insert_date, alert_type, summary as failed_quality_checks from quality.{}.alert_table where upper(alert_type) = 'ERROR_AGGREGATE' and cast(insert_timestamp as date) = '{}' and table_name = '{}' and batch_id = '{}' ".format(schema, insert_date, table_name, batch_id))

            elif alert_type == 'PROFILING':
                curs.execute("select batch_id, table_name, cast(insert_timestamp as date) as insert_date, alert_type, summary as failed_quality_checks from quality.{}.alert_table where upper(alert_type) = 'PROFILING' and cast(insert_timestamp as date) = '{}' and table_name = '{}' and batch_id = '{}'".format(schema, insert_date, table_name, batch_id))

            elif alert_type == 'INCONSISTENCY':
                curs.execute("select batch_id, table_name, cast(insert_timestamp as date) as insert_date, alert_type, summary as failed_quality_checks from quality.{}.alert_table where upper(alert_type) = 'INCONSISTENCY' and cast(insert_timestamp as date) = '{}' and table_name = '{}' and batch_id = '{}'".format(schema, insert_date, table_name, batch_id))
            records_list = curs.fetchall()
            return records_list
        except Exception as e:
            logging.error(f"Error in filter_records: {str(e)}")
            raise e

    def create_tickets_for_alert_table(RESPONSE_BATCH_ID, SMS_BATCH_ID, EMAIL_BATCH_ID):

        sf_secret = Alert.get_snowflake_info()

        params = {'snowflake_user': sf_secret['snf_user'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': 'sysadmin'
                  }

        client = boto3.client('s3')
        object_key = "artifact_config/dqf/config/alert_config/alert_system_config.json"
        env = sf_secret["env"]
        schema = sf_secret["schema"]
        if env == 'qa':
            bucket_name = "datalake-jobs-code-qa-us-east-1-299007251600-invh"
        elif env == "prod":
            bucket_name = "datalake-jobs-code-prod-us-east-1-872385779608-invh"
        else:
            bucket_name = "datalake-jobs-code-dev-us-east-1-763084030621-invh"
        obj = client.get_object(Bucket=bucket_name, Key=object_key)
        env = env.upper()
        file_content = obj['Body'].read().decode('utf-8')
        data = json.loads(file_content)
        try:
            logging.info(f"printing qualtrics batch_id's: response_batch: {RESPONSE_BATCH_ID}, sms_batch: {SMS_BATCH_ID}, email_batch: {EMAIL_BATCH_ID}")
            system_details = data["system_details"]
            for sys_details in system_details:
                if sys_details["alerts_system_name"] == "jira":
                    logging.info("Started creating the Jira tickets for distinct batches of alert table")
                    logging.info(env)
                    jir = Alert.jira_authenticate()
                    curs = SnowflakeCursor(params)
                    project = sys_details["parameter"]["field_data"]["project"]
                    issuetype = sys_details["parameter"]["field_data"]["issuetype"]
                    date_range_str = sys_details["parameter"]["date_range_str"]
                    insert_date = Alert.get_date(date_range_str)

                    curs.execute("SELECT DISTINCT batch_id, table_name FROM quality.{}.alert_table WHERE CAST(insert_timestamp AS DATE) = '{}' and tracking_ticket is null and ticket_status is null".format(schema, insert_date))
                    distinct_batches_tables = curs.fetchall()

                    current_batch_id_list = [RESPONSE_BATCH_ID, SMS_BATCH_ID, EMAIL_BATCH_ID]

                    for batch_id_table in distinct_batches_tables:
                        batch_id = batch_id_table[0]
                        table_name = batch_id_table[1]

                        if batch_id in current_batch_id_list:
                            epic_key = sys_details["parameter"]["field_data"]["epic_key"]
                            alert_types = ['ERROR_NON_AGGREGATE', 'ERROR_AGGREGATE', 'PROFILING', 'INCONSISTENCY']

                            for alert_type in alert_types:
                                custom_column_names = ['batch_id', 'table_name', 'insert_date', 'alert_type', 'failed_quality_checks']
                                filtered_records = Alert.filter_records(insert_date, alert_type, table_name, batch_id)
                                if not filtered_records:
                                    continue
                                if alert_type == 'ERROR_NON_AGGREGATE':
                                    non_aggregated = filtered_records[0][4]
                                    non_aggregated_json = json.loads(non_aggregated)
                                    non_aggregated_len = sum(len(sublist) for sublist in non_aggregated_json)
                                    sample = []
                                    for sublist in non_aggregated_json:
                                        sample.extend(sublist)
                                        if len(sample) >= 2:
                                            break
                                    sample_details = sample[0]
                                    sample_checks = sample[1]
                                    input_records_true_list = []
                                    for k, v in sample_checks.items():
                                        if v == 'True':
                                            true_key_without_suffix = k.replace('_IS_NULL', '').replace('_NOT_IN_RANGE', '').replace('_INVALID_FORMAT', '').replace('_INVALID', '').replace('_INVALID_REGEX', '')
                                            true_input_record = {k: v}
                                            input_records_true_list.append([true_input_record, {true_key_without_suffix: sample_details.get(true_key_without_suffix, 'is not being captured in table')}])
                                    filtered_records_list = []
                                    for record in filtered_records[0]:
                                        filtered_records_list.append(record)
                                    filtered_records_list[4] = input_records_true_list
                                    table_entries = ""
                                    for record in filtered_records_list:
                                        table_entries += "| " + str(record) + " |"
                                    summary = f"({alert_type}) - Failed quality check records found in {table_name} for batch {batch_id} with total records count of {non_aggregated_len}"
                                    description = f"Errors have been detected in batch {batch_id} within the '{table_name}' table. Below is a summary of the error details found in Snowflake alert_table on {insert_date} for alert type '{alert_type}': \n\n"
                                    description += "| " + " | ".join(custom_column_names) + " |\n"
                                    description += table_entries
                                    field_data = {
                                        "project": project,
                                        "summary": summary,
                                        "description": description,
                                        "issuetype": issuetype,
                                        "parent": epic_key
                                    }
                                    key = jir.create_issue(fields=field_data)
                                    logging.info("Created {} alert on alert table for batch_id {} with ticket no: {}".format(alert_type, batch_id, str(key)))
                                    update_ticket_sql = "UPDATE QUALITY.{}.ALERT_TABLE SET TRACKING_TICKET = '{}' where TRACKING_TICKET is null and CAST(insert_timestamp AS DATE) = '{}' AND upper(alert_type) = '{}' and table_name = '{}' and batch_id = '{}'".format(schema, str(key), insert_date, alert_type, table_name, batch_id)
                                    curs.execute(update_ticket_sql)
                                    update_status_sql = "UPDATE QUALITY.{}.ALERT_TABLE SET TICKET_STATUS = 'Ready for work' where TICKET_STATUS is null and CAST(insert_timestamp AS DATE) = '{}' AND upper(alert_type) = '{}' and table_name = '{}' and batch_id = '{}' ".format(schema, insert_date, alert_type, table_name, batch_id)
                                    curs.execute(update_status_sql)
                                    logging.info(f"updated tracking_ticket and ticket_status fields in the alert_table for alert_type - {alert_type}")

                                elif alert_type == 'ERROR_AGGREGATE':
                                    aggregated = filtered_records[0][4]
                                    aggregated_json = json.loads(aggregated)
                                    non_zero_values = {key: value for key, value in aggregated_json.items() if value != 0}
                                    filtered_records_list = []
                                    for record in filtered_records[0]:
                                        filtered_records_list.append(record)
                                    filtered_records_list[4] = non_zero_values
                                    table_entries = ""
                                    for record in filtered_records_list:
                                        table_entries += "| " + str(record) + " |"
                                    summary = f"({alert_type}) - Failed quality check records found in {table_name} for batch {batch_id}"
                                    description = f"Errors have been detected in batch {batch_id} within the '{table_name}' table. Below is a summary of the error details found in Snowflake alert_table on {insert_date} for alert type '{alert_type}': \n\n"
                                    description += "| " + " | ".join(custom_column_names) + " |\n"
                                    description += table_entries
                                    field_data = {
                                        "project": project,
                                        "summary": summary,
                                        "description": description,
                                        "issuetype": issuetype,
                                        "parent": epic_key
                                    }
                                    key = jir.create_issue(fields=field_data)
                                    logging.info("Created {} alert on alert table for batch_id {} with ticket no: {}".format(alert_type, batch_id, str(key)))
                                    update_ticket_sql = "UPDATE QUALITY.{}.ALERT_TABLE SET TRACKING_TICKET = '{}' where TRACKING_TICKET is null and CAST(insert_timestamp AS DATE) = '{}' AND upper(alert_type) = '{}' and table_name = '{}' and batch_id = '{}'".format(schema, str(key), insert_date, alert_type, table_name, batch_id)
                                    curs.execute(update_ticket_sql)
                                    update_status_sql = "UPDATE QUALITY.{}.ALERT_TABLE SET TICKET_STATUS = 'Ready for work' where TICKET_STATUS is null and CAST(insert_timestamp AS DATE) = '{}' AND upper(alert_type) = '{}' and table_name = '{}' and batch_id = '{}' ".format(schema, insert_date, alert_type, table_name, batch_id)
                                    curs.execute(update_status_sql)
                                    logging.info(f"updated tracking_ticket and ticket_status columns in the alert_table for alert_type - {alert_type}")

                                else:
                                    table_entries = ""
                                    for record in filtered_records:
                                        table_entries += "| " + " | ".join(str(cell) for cell in record) + " |\n"
                                    summary = f"({alert_type}) - Failed quality check records found in {table_name} for batch {batch_id}"
                                    description = f"Errors have been detected in batch {batch_id} within the '{table_name}' table. Below is a summary of the error details found in Snowflake alert_table on {insert_date} for alert type '{alert_type}': \n\n"
                                    description += "| " + " | ".join(custom_column_names) + " |\n"
                                    description += table_entries
                                    field_data = {
                                        "project": project,
                                        "summary": summary,
                                        "description": description,
                                        "issuetype": issuetype,
                                        "parent": epic_key
                                    }
                                    key = jir.create_issue(fields=field_data)
                                    logging.info("Created {} alert on alert table for batch_id {} with ticket no: {}".format(alert_type, batch_id, str(key)))
                                    update_ticket_sql = "UPDATE QUALITY.{}.ALERT_TABLE SET TRACKING_TICKET = '{}' where TRACKING_TICKET is null and CAST(insert_timestamp AS DATE) = '{}' AND upper(alert_type) = '{}' and table_name = '{}' and batch_id = '{}'".format(schema, str(key), insert_date, alert_type, table_name, batch_id)
                                    curs.execute(update_ticket_sql)
                                    update_status_sql = "UPDATE QUALITY.{}.ALERT_TABLE SET TICKET_STATUS = 'Ready for work' where TICKET_STATUS is null and CAST(insert_timestamp AS DATE) = '{}' AND upper(alert_type) = '{}' and table_name = '{}' and batch_id = '{}' ".format(schema, insert_date, alert_type, table_name, batch_id)
                                    curs.execute(update_status_sql)
                                    logging.info(f"updated tracking_ticket and ticket_status columns in the alert_table for alert_type - {alert_type}")

                        else:
                            logging.info("batch_id is not present in the alert table")

        except Exception as e:
            logging.error(f"Error in create_tickets_for_alert_table: {str(e)}")
            raise e

    def data_freshness_detection(data_freshness_config):

        sf_secret = Alert.get_snowflake_info()

        params = {'snowflake_user': sf_secret['snf_user'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': 'sysadmin'
                  }
        schema = sf_secret["schema"]
        curs = SnowflakeCursor(params)
        curs.execute("SELECT * FROM quality.{}.master_profiling_table".format(schema))
        profiling_curs = curs.fetchall()
        profiling_df = pd.DataFrame(profiling_curs, columns=[x[0] for x in curs.description])
        profiling_df = profiling_df[~profiling_df['TABLE_NAME'].isnull()]
        profiling_df = profiling_df.reset_index(drop=True)
        profiling_df['ONLY_TABLE_NAME'] = ''
        for ip in range(min(profiling_df.index), len(profiling_df)):
            profiling_df.loc[ip, 'ONLY_TABLE_NAME'] = profiling_df.loc[ip, 'TABLE_NAME'].split(".")[-1]
        prof_list = list(profiling_df['ONLY_TABLE_NAME'].unique())
        # data_freshness_config = Variable.get("data_freshness_config")
        tables_to_check = data_freshness_config['tables_to_check']
        previous_batches_count = data_freshness_config['previous_batches_count']
        quantile_multiplier = data_freshness_config['quantile_multiplier']
        final_df = pd.DataFrame()
        for i in prof_list:
            for j in tables_to_check:
                if i == j:
                    previous_df = profiling_df[profiling_df['ONLY_TABLE_NAME'] == i]
                    current_datetime = datetime.now()
                    curent_table_name = previous_df['TABLE_NAME'].unique()[0]
                    r = {}
                    for q in list(profiling_df.columns):
                        if q == 'TABLE_NAME':
                            r[q] = curent_table_name
                        elif q == 'BATCH_ID':
                            new_batch_id = uuid.uuid1()
                            pseudo_batch_id = "PSEUDO_" + str(new_batch_id)
                            r[q] = pseudo_batch_id
                        elif q == 'DATE_OF_PROFILING':
                            r[q] = current_datetime
                        elif q == 'RECORDS_PROCESSED':
                            r[q] = 0
                        else:
                            r[q] = 'None'
                    current_df = pd.DataFrame([r])
                    current_df['DATE_OF_PROFILING'] = pd.to_datetime(current_df['DATE_OF_PROFILING']).dt.strftime('%Y-%m-%d %H:%M:%S')
                    current_df['DATE_OF_PROFILING'] = pd.to_datetime(current_df['DATE_OF_PROFILING'])
                    combined_df = pd.concat([previous_df, current_df])
                    max_dop = combined_df['DATE_OF_PROFILING'].max()
                    combined_df = combined_df.sort_values(by='DATE_OF_PROFILING', ascending=True)
                    combined_df = combined_df.reset_index()
                    k = combined_df[combined_df['DATE_OF_PROFILING'] == max_dop].index.values[0]
                    refresh_calc_df = combined_df.loc[k - previous_batches_count + 1:k]
                    refresh_calc_df = refresh_calc_df.sort_values(by='DATE_OF_PROFILING', ascending=False)
                    refresh_calc_df['DATE_OF_PROFILING'] = pd.to_datetime(refresh_calc_df['DATE_OF_PROFILING']).dt.strftime('%Y-%m-%d %H:%M:%S')
                    refresh_calc_df['DATE_OF_PROFILING'] = pd.to_datetime(refresh_calc_df['DATE_OF_PROFILING'])
                    refresh_calc_df['DOP_DATE'] = refresh_calc_df['DATE_OF_PROFILING'].dt.date
                    refresh_calc_df['PREVIOUS_BATCH_INSERT_DATE'] = refresh_calc_df['DOP_DATE'].shift(-1)
                    refresh_calc_df.rename({'RECORDS_PROCESSED': 'CURRENT_BATCH_COUNT', 'DOP_DATE': 'CURRENT_BATCH_INSERT_DATE'}, axis=1, inplace=True)
                    refresh_calc_df['PREVIOUS_BATCH_COUNT'] = refresh_calc_df['CURRENT_BATCH_COUNT'].shift(-1)
                    refresh_calc_df['DATE_CHANGED_YN'] = np.where(refresh_calc_df['CURRENT_BATCH_INSERT_DATE'] == refresh_calc_df['PREVIOUS_BATCH_INSERT_DATE'], 'N', 'Y')
                    refresh_calc_df['BATCH_COUNT_CHANGED_YN'] = np.where(refresh_calc_df['CURRENT_BATCH_COUNT'] - refresh_calc_df['PREVIOUS_BATCH_COUNT'] != 0, 'Y', 'N')
                    refresh_calc_df['PREVIOUS_BATCH_INSERT_TIMESTAMP'] = refresh_calc_df['DATE_OF_PROFILING'].shift(-1)
                    refresh_calc_df.rename({'DATE_OF_PROFILING': 'CURRENT_BATCH_INSERT_TIMESTAMP'}, axis=1, inplace=True)
                    refresh_calc_df = refresh_calc_df[~refresh_calc_df['PREVIOUS_BATCH_INSERT_TIMESTAMP'].isnull()]
                    refresh_calc_df['CHANGE_IN_DAYS'] = (pd.to_datetime(refresh_calc_df['CURRENT_BATCH_INSERT_DATE']) - pd.to_datetime(refresh_calc_df['PREVIOUS_BATCH_INSERT_DATE'])).dt.days
                    refresh_calc_df['CHANGE_IN_HOURS'] = np.round(abs(refresh_calc_df['CURRENT_BATCH_INSERT_TIMESTAMP'] - refresh_calc_df['PREVIOUS_BATCH_INSERT_TIMESTAMP']) / pd.Timedelta(hours=1), 2)
                    refresh_calc_df = refresh_calc_df[::-1]
                    refresh_calc_df['DAYS_VALUES'] = [x.values.tolist()[:-1] for x in refresh_calc_df['CHANGE_IN_DAYS'].rolling(len(refresh_calc_df))]
                    refresh_calc_df['HOURS_VALUES'] = [x.values.tolist()[:-1] for x in refresh_calc_df['CHANGE_IN_HOURS'].rolling(len(refresh_calc_df))]
                    refresh_calc_df = refresh_calc_df.reset_index()
                    refresh_calc_df['MEAN_DAYS'] = ''
                    refresh_calc_df['STD_DEV_DAYS'] = ''
                    refresh_calc_df['MEAN_HOURS'] = ''
                    refresh_calc_df['STD_DEV_HOURS'] = ''
                    for x in range(min(refresh_calc_df.index), len(refresh_calc_df)):
                        refresh_calc_df.at[x, 'MEAN_DAYS'] = np.round(np.mean(refresh_calc_df['DAYS_VALUES'][x]), 3)
                        refresh_calc_df.at[x, 'STD_DEV_DAYS'] = np.round(np.std(refresh_calc_df['DAYS_VALUES'][x]), 3)
                        refresh_calc_df.at[x, 'MEAN_HOURS'] = np.round(np.mean(refresh_calc_df['HOURS_VALUES'][x]), 3)
                        refresh_calc_df.at[x, 'STD_DEV_HOURS'] = np.round(np.std(refresh_calc_df['HOURS_VALUES'][x]), 3)
                    refresh_calc_df = refresh_calc_df[~refresh_calc_df['PREVIOUS_BATCH_INSERT_TIMESTAMP'].isnull()]
                    for w in list(refresh_calc_df.index):
                        refresh_calc_df.at[w, 'PREVIOUS_BATCH_INSERT_TIMESTAMP_STR'] = str(refresh_calc_df['PREVIOUS_BATCH_INSERT_TIMESTAMP'][w])
                    refresh_calc_df['PREVIOUS_BATCH_INSERT_TIMESTAMP_ALL'] = [x.values.tolist()[:-1] for x in refresh_calc_df['PREVIOUS_BATCH_INSERT_TIMESTAMP_STR'].rolling(len(refresh_calc_df))]
                    for e in range(min(refresh_calc_df.index), len(refresh_calc_df)):
                        refresh_calc_df.loc[e, 'LOWER_RANGE_VALUE_H'] = np.round(refresh_calc_df.loc[e, 'MEAN_HOURS'] - quantile_multiplier * refresh_calc_df.loc[e, 'STD_DEV_HOURS'], 3)
                        refresh_calc_df.loc[e, 'UPPER_RANGE_VALUE_H'] = np.round(refresh_calc_df.loc[e, 'MEAN_HOURS'] + quantile_multiplier * refresh_calc_df.loc[e, 'STD_DEV_HOURS'], 3)
                        refresh_calc_df.loc[e, 'DATA_REFRESHED_H'] = np.where((refresh_calc_df.loc[e, 'CHANGE_IN_HOURS'] >= refresh_calc_df.loc[e, 'LOWER_RANGE_VALUE_H']) & (refresh_calc_df.loc[e, 'CHANGE_IN_HOURS'] <= refresh_calc_df.loc[e, 'UPPER_RANGE_VALUE_H']), 'Y', 'N')
                        refresh_calc_df.loc[e, 'LOWER_RANGE_VALUE_D'] = np.round(refresh_calc_df.loc[e, 'MEAN_DAYS'] - quantile_multiplier * refresh_calc_df.loc[e, 'STD_DEV_DAYS'], 3)
                        refresh_calc_df.loc[e, 'UPPER_RANGE_VALUE_D'] = np.round(refresh_calc_df.loc[e, 'MEAN_DAYS'] + quantile_multiplier * refresh_calc_df.loc[e, 'STD_DEV_DAYS'], 3)
                        refresh_calc_df.loc[e, 'DATA_REFRESHED_D'] = np.where((refresh_calc_df.loc[e, 'CHANGE_IN_DAYS'] >= refresh_calc_df.loc[e, 'LOWER_RANGE_VALUE_D']) & (refresh_calc_df.loc[e, 'CHANGE_IN_DAYS'] <= refresh_calc_df.loc[e, 'UPPER_RANGE_VALUE_D']), 'Y', 'N')

                    refresh_calc_df = refresh_calc_df[['BATCH_ID', 'CURRENT_BATCH_INSERT_TIMESTAMP', 'CURRENT_BATCH_COUNT', 'CURRENT_BATCH_INSERT_DATE', 'PREVIOUS_BATCH_INSERT_DATE', 'PREVIOUS_BATCH_COUNT', 'DATE_CHANGED_YN',
                                                       'BATCH_COUNT_CHANGED_YN', 'PREVIOUS_BATCH_INSERT_TIMESTAMP', 'PREVIOUS_BATCH_INSERT_TIMESTAMP_ALL', 'DAYS_VALUES', 'HOURS_VALUES', 'MEAN_DAYS', 'STD_DEV_DAYS', 'MEAN_HOURS', 'STD_DEV_HOURS',
                                                       'CHANGE_IN_DAYS', 'CHANGE_IN_HOURS', 'LOWER_RANGE_VALUE_H', 'UPPER_RANGE_VALUE_H', 'LOWER_RANGE_VALUE_D', 'UPPER_RANGE_VALUE_D', 'DATA_REFRESHED_H', 'DATA_REFRESHED_D']]

                    refresh_calc_df['desc'] = ''
                    for z in list(refresh_calc_df.index):
                        # d = {}
                        k = refresh_calc_df['PREVIOUS_BATCH_INSERT_TIMESTAMP_ALL'][z]
                        t = refresh_calc_df['DAYS_VALUES'][z]
                        g = refresh_calc_df['HOURS_VALUES'][z]
                        # df = pd.DataFrame({'PREVIOUS_BATCH_INSERT_TIMESTAMP_ALL': k, 'DAYS_VALUES': t, 'HOURS_VALUES': g})
                        # d = df.to_json(orient='records')
                        insert_dict = {}
                        # insert_dict['records_considered'] = d
                        insert_dict['DAYS_VALUES'] = t
                        insert_dict['HOURS_VALUES'] = g
                        insert_dict['CHANGE_IN_HOURS'] = str(refresh_calc_df['CHANGE_IN_HOURS'][z])
                        insert_dict['CHANGE_IN_DAYS'] = str(refresh_calc_df['CHANGE_IN_DAYS'][z])
                        insert_dict['MEAN_DAYS'] = str(np.round(refresh_calc_df['MEAN_DAYS'][z], 3))
                        insert_dict['MEAN_HOURS'] = str(refresh_calc_df['MEAN_HOURS'][z])
                        insert_dict['STD_DEV_DAYS'] = str(refresh_calc_df['STD_DEV_DAYS'][z])
                        insert_dict['STD_DEV_HOURS'] = str(refresh_calc_df['STD_DEV_HOURS'][z])
                        insert_dict['LOWER_RANGE_VALUE_H'] = str(refresh_calc_df['LOWER_RANGE_VALUE_H'][z])
                        insert_dict['UPPER_RANGE_VALUE_H'] = str(refresh_calc_df['UPPER_RANGE_VALUE_H'][z])
                        insert_dict['LOWER_RANGE_VALUE_D'] = str(refresh_calc_df['LOWER_RANGE_VALUE_D'][z])
                        insert_dict['UPPER_RANGE_VALUE_D'] = str(refresh_calc_df['UPPER_RANGE_VALUE_D'][z])
                        insert_dict['DATA_REFRESHED_H'] = str(refresh_calc_df['DATA_REFRESHED_H'][z])
                        insert_dict['DATA_REFRESHED_D'] = str(refresh_calc_df['DATA_REFRESHED_D'][z])
                        insert_dict['min_timestamp'] = str(min(refresh_calc_df['CURRENT_BATCH_INSERT_TIMESTAMP']))
                        insert_dict['max_timestamp'] = str(max(refresh_calc_df['CURRENT_BATCH_INSERT_TIMESTAMP']))
                        insert_dict['previous_batches_count'] = previous_batches_count
                        insert_dict['quantile_multiplier'] = quantile_multiplier
                        refresh_calc_df.at[z, 'desc'] = str(insert_dict)
                    y = refresh_calc_df[refresh_calc_df['BATCH_ID'] == pseudo_batch_id].index.values[0]
                    if (refresh_calc_df[refresh_calc_df['BATCH_ID'] == pseudo_batch_id]['DATA_REFRESHED_H'][y] == 'Y') & (refresh_calc_df[refresh_calc_df['BATCH_ID'] == pseudo_batch_id]['DATA_REFRESHED_D'][y] == 'Y'):
                        data_refresh_outlier_yn = 'False'
                    else:
                        data_refresh_outlier_yn = 'True'
                    freshness_description = refresh_calc_df[refresh_calc_df['BATCH_ID'] == pseudo_batch_id]['desc'][y]
                    current_df['IS_DATA_REFRESH_OUTLIER'] = data_refresh_outlier_yn
                    current_df['DATA_FRESHNESS_DESCRIPTION'] = freshness_description
                    current_df['DATE_OF_PROFILING_STR'] = ''
                    for w in list(current_df.index):
                        current_df.at[w, 'DATE_OF_PROFILING_STR'] = str(current_df['DATE_OF_PROFILING'][w])
                    req_df = current_df[['TABLE_NAME', 'DATE_OF_PROFILING', 'IS_DATA_REFRESH_OUTLIER']]
                    final_df = pd.concat([final_df, req_df])
        final_df_2 = final_df.reset_index()
        final_df_2.drop(columns=['index'], inplace=True, axis=1)

        outlier_desc = final_df_2.to_json(orient='records')
        outlier_desc_list = eval(outlier_desc)
        outlier_desc_json = json.dumps(outlier_desc_list)

        curs.execute("""INSERT INTO QUALITY.{}.ALERT_TABLE (
                    BATCH_ID,
                INSERT_TIMESTAMP,
                TABLE_NAME,
                ACTION,
                TRACKING_TICKET,
                TICKET_STATUS,
                UPDATE_TIMESTAMP,
                ALERT_TYPE,
                ACTION_ON,
                ACTION_STATUS,
                FRESHNESS_DESCRIPTION
                    )
                    VALUES (
                        '{}',
                        CURRENT_TIMESTAMP(),
                        'QUALTRICS',
                        '',
                        '',
                        '',
                        '',
                        'DAG-PIPELINE',
                        '',
                        '',
                        '{}'
                    );
                        """.format(schema, pseudo_batch_id, outlier_desc_json))

    def add_dag_details(dag_id, response_batch_id, sms_batch_id, email_batch_id):

        sf_secret = Alert.get_snowflake_info()

        params = {'snowflake_user': sf_secret['snf_user'],
                  'account': sf_secret['snf_account'],
                  'warehouse': sf_secret['warehouse'],
                  'database': sf_secret['database'],
                  'schema': sf_secret['schema'],
                  'snowflake_role': 'sysadmin'
                  }
        schema = sf_secret["schema"]
        curs = SnowflakeCursor(params)

        curs.execute("UPDATE quality.{}.master_profiling_table SET DAG_ID = '{}' where BATCH_ID in ('{}','{}','{}')".format(schema, dag_id, response_batch_id, sms_batch_id, email_batch_id))
        curs.execute("UPDATE quality.{}.master_error_table SET DAG_ID = '{}' where BATCH_ID in ('{}','{}','{}')".format(schema, dag_id, response_batch_id, sms_batch_id, email_batch_id))
        curs.execute("UPDATE quality.{}.master_data_inconsistency SET DAG_ID = '{}' where BATCH_ID in ('{}','{}','{}')".format(schema, dag_id, response_batch_id, sms_batch_id, email_batch_id))
