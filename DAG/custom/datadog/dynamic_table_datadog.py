from datadog_api_client.v2 import ApiClient, Configuration
from datadog_api_client.v2.api.logs_api import LogsApi
from datadog_api_client.v2.model.http_log import HTTPLog
from datadog_api_client.v2.model.http_log_item import HTTPLogItem
from typing import List
import logging
import boto3


class LogstoDatadog:

    def __init__(self, df, ddsource_value):
        self.df = df
        df_columns = list(self.df.head())
        self.ddsource_value = ddsource_value
        logging.info(df_columns)
        ref_columns = ['message', 'env', 'service', 'status', 'table_name', 'info']
        try:
            for i in ref_columns:
                if i in df_columns:
                    pass
                else:
                    raise Exception(
                        "column is missing from dataframe,column_name:", i)
        except Exception as err:
            raise err
        self.logstodatadog()

    # process logsitems and sends them to Datadog
    def logstodatadog(self):
        logs = []
        try:
            for i, j in self.df.iterrows():
                status_values = ''

                # Set log level based on status
                if j['status'] == 'SUCCEEDED':
                    status_values = 'Ok'
                elif j['status'] == 'FAILED':
                    logging.info("FAILED Table is : ", j['table_name'])
                    status_values = "Error"
                elif j['status'] == 'UPSTREAM_FAILED':
                    logging.info("UPSTREAM_FAILED Table is ", j['table_name'])
                    status_values = "Error"
                else:
                    logging.info("OTHER STATE And Table is ", j['table_name'])
                    table_name = j['table_name']
                    j['message'] = f"{table_name} - is currently in {j['run_status']} State."
                    status_values = "Info"

                # Append logs
                logs.append(HTTPLogItem(
                    message=str(j['message']),
                    ddtags="env:" + j['env'],
                    hostname="snowflake",
                    ddsource=self.ddsource_value,
                    service=j['service'],
                    run_status=j['run_status'],
                    table_name=j['table_name'],
                    run_statistics=str(j['run_statistics']),
                    database=j['database'],
                    schema=j['schema'],
                    data_timestamp=str(j['data_timestamp']),
                    info=str(j['info']),
                    state_message=j['state_message'],
                    status=status_values
                ))
            for log_items in self.chunker(logs):
                self.send_logs(log_items)
        except Exception as err:
            raise err

    # divide logs to smaller chunks
    def chunker(self, seq):
        # Maximum array size should be from datadog docs
        max_list_size = 1000
        size = max_list_size
        print(len(seq))
        return (seq[pos:pos + size] for pos in range(0, len(seq), size))

    # sending logs to Datadog
    def send_logs(self, body: List[HTTPLogItem]):
        body = HTTPLog(body)
        # datadog api key datadog_api_key = client.get_parameter(
        session = boto3.session.Session()
        client = session.client('ssm', region_name='us-east-1')
        datadog_api_key = client.get_parameter(
            Name='/apps/datadog/agent/dd-api-key', WithDecryption=True)
        dd_api_key = datadog_api_key.get('Parameter').get('Value')

        try:
            configuration = Configuration()
            configuration.api_key["apiKeyAuth"] = dd_api_key
            configuration.server_variables["site"] = "datadoghq.com"
            with ApiClient(configuration) as api_client:
                api_instance = LogsApi(api_client)
                response = api_instance.submit_log(
                    body=body, content_encoding='gzip')
                logging.info(response)
                logging.info("DBT logs pushed to datadog")
        except Exception as err:
            raise err
