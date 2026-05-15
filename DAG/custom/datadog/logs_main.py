from datadog_api_client.v2 import ApiClient, Configuration
from datadog_api_client.v2.api.logs_api import LogsApi
from datadog_api_client.v2.model.http_log import HTTPLog
from datadog_api_client.v2.model.http_log_item import HTTPLogItem
from typing import List
import logging
import boto3


class LogstoDatadog:

    def __init__(self, df):
        self.df = df
        df_columns = list(self.df.head())
        logging.info(df_columns)
        ref_columns = ['message', 'env', 'service', 'status', 'name', 'info']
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
                logs.append(HTTPLogItem(
                    message=j['message'],
                    ddtags="env:" + j['env'],
                    hostname="al655.us1.dbt.com",
                    ddsource="dbt",
                    service=j['service'],
                    status=j['status'],
                    table_name=j['name'],
                    info=j['info']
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
        return (seq[pos:pos + size] for pos in range(0, len(seq), size))

    # sending logs to Datadog
    def send_logs(self, body: List[HTTPLogItem]):
        body = HTTPLog(body)
        # datadog api key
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
