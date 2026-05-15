from .logs_main import LogstoDatadog
import pandas as pd
import requests
import json
import logging

DBT_END_POINT = "https://al655.us1.dbt.com/api/v2"


class Dbt_logs(LogstoDatadog):

    def __init__(self, dbt_access_token, account_id, run_id):
        self.dbt_access_token = dbt_access_token
        self.account_id = account_id
        self.run_id = run_id
        self.df = pd.DataFrame(
            columns=['name', 'service', 'status', 'message',
                     'env', 'info'])
        self.get_step_response()
        super().__init__(self.df)

    def get_step_response(self):
        self.headers = {
            "Authorization": f"Token {self.dbt_access_token}"
        }
        try:
            step_response = requests.get(
                f"{DBT_END_POINT}/accounts/{self.account_id}"
                f"/runs/{self.run_id}/?include_related=[\"run_steps\"]",
                headers=self.headers, timeout=200)
            step_response_body = step_response.json()
            logging.info("fetched response results")
            self.env_name = self.get_env_name(
                step_response_body['data']['environment_id'])

            for step in step_response_body['data']['run_steps']:
                self.get_run_result_response(step)
        except Exception as err:
            raise err

    def get_env_name(self, env_id):
        try:
            env_response = requests.get(
                f"{DBT_END_POINT}/accounts/{self.account_id}/"
                f"environments/{env_id}",
                headers=self.headers, timeout=100)
            env_res_body = env_response.json()
            env_name = env_res_body['data']['name']
            env_final_name = 'dev'
            if env_name in ('SNF_DEVELOPMENT', 'DFF_DEV'):
                env_final_name = 'dev'
            elif env_name in ('SNF_QA', 'DFF_QA'):
                env_final_name = 'qa'
            elif env_name in ('SNF_PROD', 'DFF_PROD'):
                env_final_name = 'prod'
            return env_final_name
        except Exception as err:
            raise err

    def get_job_name(self, job_id):
        try:
            job_response = requests.get(
                f"{DBT_END_POINT}/accounts/{self.account_id}/"
                f"jobs/{job_id}/",
                headers=self.headers, timeout=100)
            job_res_body = job_response.json()
            job_name = job_res_body['data']['name']
            return job_name
        except Exception as err:
            raise err

    def get_run_result_response(self, step):
        try:
            run_result_response = requests.get(
                f"{DBT_END_POINT}/accounts/{self.account_id}/runs/"
                f"{self.run_id}/artifacts/"
                f"run_results.json?step={step['index']}",
                headers=self.headers, timeout=600)
            if run_result_response.status_code == 200:
                run_results_response_body = run_result_response.json()
                self.results_data(step, run_results_response_body)
        except Exception as err:
            raise err

    def results_data(self, step_data, response_body):
        try:
            for i in range(len(response_body['results'])):

                # Define an f-string
                fstr = f'''\
                {{
                    "project": "{response_body['results'][
                        i]['unique_id'].split(".")[1]}",
                    "type": "{response_body['results'][
                        i]['unique_id'].split(".")[0]}",
                    "job_name": "{self.get_job_name(response_body['metadata'][
                        'env']['DBT_CLOUD_JOB_ID'])}",
                    "rows_affected": "{response_body['results'][
                        i]['adapter_response'][
                            'rows_affected'] if response_body['results'][
                                i]['status'] =="success" else None}",
                    "start_time": "{response_body['results'][i]['timing'][
                        0]['started_at'] if response_body[
                            'results'][i]['status'] =="success" else None}",
                    "end_time": "{response_body['results'][i]['timing'][1][
                        'completed_at'] if response_body['results'][
                            i]['status'] =="success" else None}",
                    "run_reason": "{response_body['metadata']['env'][
                        'DBT_CLOUD_RUN_REASON']}",
                    "step_no": "{step_data['index']}",
                    "step_name": "{step_data['name']}",
                    "step_status": "{step_data['status_humanized']}",
                    "run_duration": "{round(response_body['results'][i][
                    'execution_time'] if response_body[
                            'results'][i]['status'] =="success" else 0,2)}"
                }}
                '''
            # Evaluate the f-string expression and convert it to a JSON object
                info_json_dumps = json.dumps(fstr)
                info_json_object = json.loads(info_json_dumps)

                new_row = pd.DataFrame(
                    {'name': response_body['results'][
                        i]['unique_id'].split(".")[2],
                        'service': "DBT",
                        'env': self.env_name,
                        'status': response_body['results'][i]['status'],
                        'message': f'{info_json_object}',
                        'info': response_body['results'][i]['message']
                        if response_body['results'][i]['status'] == "error"
                        else (
                     "INSERT and UPDATE Operations"
                     if response_body['results'][i]['unique_id'].split(".")
                     [0] == 'model' else "INSERT Operation")},
                    index=[len(self.df)])
                self.df = pd.concat([self.df, new_row], ignore_index=True)
        except Exception as err:
            raise err
