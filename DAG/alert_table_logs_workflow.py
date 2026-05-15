from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_utility import SnowflakeCursor
import airflow.utils.dates
import boto3
import pandas as pd
import logging
from airflow.models import Variable
from io import BytesIO
from datadog_api_client.v2 import ApiClient, Configuration
from datadog_api_client.v2.api.logs_api import LogsApi
from datadog_api_client.v2.model.http_log import HTTPLog
from datadog_api_client.v2.model.http_log_item import HTTPLogItem
from typing import List
import json
from datetime import timedelta

default_args = {
    "owner": "data-and-analytics",
    "start_date": airflow.utils.dates.days_ago(1),
    "provide_context": True,
    "retries": 2,
}

dag = DAG(
    "alert-table-logs-workflow",
    default_args=default_args,
    catchup=False,
    schedule_interval="0 */1 * * *",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
)


# logs to datadog
class LogstoDatadog:

    def __init__(self, df, schema_drift_df):
        self.df = df
        self.schema_drift_df = schema_drift_df
        df_columns = list(self.df.head())
        logging.info(df_columns)
        ref_columns = ["message", "env", "service", "status", "table_name"]
        try:
            for i in ref_columns:
                if i in df_columns:
                    pass
                else:
                    raise Exception(
                        "column is missing from dataframe,column_name:", i)
        except Exception as err:
            raise err
        self.process_logs(self.df, "snowflake-data-quality", self.get_general_log_fields)
        self.process_logs(self.schema_drift_df, "schema-drift", self.get_schema_drift_fields)

    # process logsitems and sends them to Datadog
    def process_logs(self, df, service_name, extra_fields=None):
        logs = []
        if df.empty:
            return
        try:
            df["summary"] = df["summary"].apply(lambda x: json.loads(x) if isinstance(x, str) else x)
            for _, row in df.iterrows():
                log_item = HTTPLogItem(
                    message=str(row["message"]),
                    ddtags=f"env:{row['env']}",
                    hostname="snowflake",
                    ddsource="alert_table",
                    service=service_name,
                    status=row["status"],
                    table_name=row["table_name"],
                    batchid=str(row["batch_id"]),
                    insert_timestamp=str(row["insert_timestamp"]),
                    alert_type=row["alert_type"],
                    action_on=str(row["action_on"]),
                    **(extra_fields(row) if extra_fields else {}),
                )
                logs.append(log_item)

            for log_items in self.chunker(logs):
                self.send_logs_to_datadog(log_items)

        except Exception as err:
            logging.error(f"Error processing logs for {service_name}: {err}")
            raise err

    def get_general_log_fields(self, row):
        """Extracts general alert fields from a row."""
        summary = row["summary"] if row["summary"] is not None else {}
        return {
            "is_data_refresh_outlier": str(summary.get("is_data_refresh_outlier", None)),
            "is_velocity_outlier": str(summary.get("is_velocity_outlier", None)),
            "is_volume_outlier": str(summary.get("is_volume_outlier", None)),
            "records_processed": str(summary.get("records_processed", None)),
            "total_data_volume": str(summary.get("total_data_volume", None)),
            "dag_id": row.get("dag_id"),
            "team": str(row.get("team")) if row.get("dag_id") is not None else None}

    def get_schema_drift_fields(self, row):
        """Extracts schema drift fields from a row."""
        summary = row.get("summary", {})
        return {
            "schema_drift_table_name": summary.get("SCHEMA_DRIFT_TABLE_NAME"),
            "schema_drift_column_name": summary.get("SCHEMA_DRIFT_COLUMN_NAME"),
            "schema_drift_column_data_type": summary.get("SCHEMA_DRIFT_COLUMN_DATA_TYPE"),
            "dbt_valid_from": summary.get("DBT_VALID_FROM"),
            "dbt_valid_to": summary.get("DBT_VALID_TO")}

    # divide logs to smaller chunks
    def chunker(self, seq):
        max_list_size = 1000
        size = max_list_size
        logging.info(len(seq))
        return (seq[pos: pos + size] for pos in range(0, len(seq), size))

    def send_logs_to_datadog(self, body: List[HTTPLogItem]):
        body = HTTPLog(body)
        session = boto3.session.Session()
        client = session.client("ssm", region_name="us-east-1")
        datadog_api_key = client.get_parameter(
            Name="/apps/datadog/agent/dd-api-key", WithDecryption=True
        )
        dd_api_key = datadog_api_key.get("Parameter").get("Value")

        try:
            configuration = Configuration()
            configuration.api_key["apiKeyAuth"] = dd_api_key
            configuration.server_variables["site"] = "datadoghq.com"
            with ApiClient(configuration) as api_client:
                api_instance = LogsApi(api_client)
                response = api_instance.submit_log(
                    body=body, content_encoding="gzip")
                logging.info(response)
                logging.info("DBT logs pushed to datadog")
        except Exception as err:
            raise err


def get_snowflake_info(ssm_client):

    logging.info("Getting env info")
    env_value = Variable.get("env")

    snf_acc_param = ssm_client.get_parameter(
        Name="/users/snowflake/account", WithDecryption=True
    )
    snf_acc_value = snf_acc_param.get("Parameter").get("Value")

    snf_user_param = ssm_client.get_parameter(
        Name="/users/snowflake/account/user", WithDecryption=True
    )
    snf_user_value = snf_user_param.get("Parameter").get("Value")

    snf_key_param = ssm_client.get_parameter(
        Name="/users/snowflake/account/password", WithDecryption=True
    )
    snf_key_value = snf_key_param.get("Parameter").get("Value")

    env_var = {
        "env": env_value,
        "snf_account": snf_acc_value,
        "snf_user": snf_user_value,
        "snf_key": snf_key_value,
    }

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"
    env_var['database'] = 'QUALITY'

    return env_var


def set_connection_to_snowflake(sf_secret):
    params = {
        "snowflake_user": sf_secret["snf_user"],
        "password": sf_secret["snf_key"],
        "account": sf_secret["snf_account"],
        "warehouse": sf_secret["warehouse"],
        "database": sf_secret["database"],
        "schema": sf_secret["env"].upper(),
        "snowflake_role": sf_secret["role"]
    }
    cursor = SnowflakeCursor(params)
    return cursor


def find_target_dict(nested_json, target_keys=None):

    if isinstance(nested_json, dict):

        if all(key in nested_json for key in target_keys):
            return nested_json

    elif isinstance(nested_json, list):

        for item in nested_json:
            result = find_target_dict(item, target_keys)

            if result:
                return result
    return None


# Function to parse the JSON string and apply the find_target_dict
def parse_and_find_target(json_str):
    try:
        # Parse the string into a JSON object
        parsed_json = json.loads(json_str)
    except Exception as e:
        # Return None if the string can't be parsed
        logging.error(f"failed to split the key from the dict with error:{e}")
        return None

    target_keys = [
        "is_data_refresh_outlier",
        "is_velocity_outlier",
        "is_volume_outlier",
        "records_processed",
        "total_data_volume"
    ]

    # Apply the find_target_dict function on the parsed JSON
    return find_target_dict(parsed_json, target_keys)


def logs_to_datadog():
    session = boto3.session.Session()
    client = session.client("ssm", region_name="us-east-1")
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    dates_str = Variable.get("alert_table_dates")

    env = sf_secret["env"]
    env_upper_case = env.upper()

    command = f"""With error_table as
                (select distinct batch_id, output_table, input_data_source, dag_id from quality.{sf_secret['env']}.master_error_table
                where dag_id is not null),
                incon_table as
                (select distinct batch_id, output_data_target, input_data_source, dag_id from quality.{sf_secret['env']}.MASTER_DATA_INCONSISTENCY
                where dag_id is not null),
                prof_table as
                (select distinct batch_id, table_name, dag_id from quality.{sf_secret['env']}.master_profiling_table
                where dag_id is not null)
                select  distinct 'snowflake-data-quality' as service,
                        a.alert_type ||' alert on ' || ACTION_ON ||' in table ' || a.table_name as message,
                        '{env_upper_case}' as env,
                        'ERROR' as status,
                        a.table_name,
                        a.batch_id,
                        a.insert_timestamp,
                        a.action,
                        a.alert_type,
                        a.action_on,
                        a.summary,
                COALESCE(b.dag_id, c.dag_id, d.dag_id) AS dag_id
                FROM quality.{sf_secret['env']}.alert_table a
                LEFT JOIN  prof_table b
                    ON b.batch_id = a.batch_id AND b.table_name = a.table_name
                LEFT JOIN error_table c
                    ON c.batch_id = a.batch_id AND (c.output_table = a.table_name OR c.input_data_source = a.table_name)
                LEFT JOIN incon_table d
                    ON d.batch_id = a.batch_id AND (d.output_data_target = a.table_name OR d.input_data_source = a.table_name)
                    where TO_CHAR(a.INSERT_TIMESTAMP, 'YYYY-MM-DD HH:MI:SS') > '{dates_str}';"""
    logging.info(command)

    cursor.execute(command)

    column_names = [
        "service",
        "message",
        "env",
        "status",
        "table_name",
        "batch_id",
        "insert_timestamp",
        "action",
        "alert_type",
        "action_on",
        "summary",
        "dag_id",
    ]

    alert_table_recs = cursor.fetchall()

    df = pd.DataFrame(alert_table_recs, columns=column_names)
    schema_drift_df = df[df['alert_type'] == 'SCHEMA_DRIFT']
    df = df[df['alert_type'] != 'SCHEMA_DRIFT']

    df["summary"] = df["summary"].apply(parse_and_find_target)

    if len(df) > 0 or len(schema_drift_df) > 0:
        s3 = boto3.client("s3")
        account_id = Variable.get("account_id")

        try:
            mwaa_account_type = Variable.get("mwaa_account_type")
        except Exception:
            mwaa_account_type = None

        if mwaa_account_type:
            file_content = s3.get_object(
                Bucket=f"datalake-jobs-code-{env}-invh",
                Key="dna-datalake-airflow/dag/custom/common/dag-owner-mappings.csv",
            )["Body"].read()
        else:
            file_content = s3.get_object(
                Bucket=f"datalake-jobs-code-{env}-us-east-1-{account_id}-invh",
                Key="dna-datalake-airflow/dag/custom/common/dag-owner-mappings.csv",
            )["Body"].read()

        dag_df = pd.read_csv(BytesIO(file_content))

        df = df.merge(dag_df, how="left", on="dag_id")
        LogstoDatadog(df, schema_drift_df)
        if len(df) > 0:
            max_datetime = df['insert_timestamp'].max().strftime("%Y-%m-%d %H:%M:%S")
        elif len(schema_drift_df) > 0:
            max_datetime = schema_drift_df['insert_timestamp'].max().strftime("%Y-%m-%d %H:%M:%S")
        Variable.set("alert_table_dates", max_datetime)

    else:
        logging.info('Marking this job as success because no data available in alert table during this time')


alert_logs_task = PythonOperator(
    task_id="logs_task", python_callable=logs_to_datadog, dag=dag, provide_context=True
)

alert_logs_task
