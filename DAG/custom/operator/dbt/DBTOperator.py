"""DBT Custom Operator"""
import logging
import time
from typing import List, Optional
import requests
from requests import HTTPError, Timeout, ConnectionError
from airflow.exceptions import AirflowFailException
from airflow.models.baseoperator import BaseOperator
from custom.common.DBT_Audit import DBT_AUDIT
from custom.datadog.dbt_logs_to_dd import Dbt_logs
import boto3
import re
DBT_API_BASE_URL = "https://al655.us1.dbt.com/api/v2/accounts"


class DBTOperator(BaseOperator):
    """DBT Operators"""
    template_fields = ['steps_override']

    def __init__(
            self, job_name: str,
            token: Optional[str] = None, account_id: Optional[int] = None,
            job_id: Optional[int] = None,
            cause: Optional[str] = "triggered by Airflow Operator",
            timeout: Optional[int] = 600, check_interval: Optional[int] = 30,
            steps_override: Optional[List[str]] = None,
            *args,
            **kwargs):
        # self.token = token
        # self.account_id = account_id
        self.job_name = job_name
        self.job_id = job_id
        self.cause = cause
        self.timeout = timeout
        self.check_interval = check_interval
        self.steps_override = steps_override
        super(DBTOperator, self).__init__(*args, **kwargs)

    def execute(self, context):
        """execution starts here"""
        if self.timeout < self.check_interval:
            logging.error('Error : Timeout time is less then Interval time')
            raise AirflowFailException('Error: Invalid time interval!!!')
        conn = self.authentication()
        if conn['status']['code'] == 200:
            if self.job_id is None:
                dbt_job_id = self.fetch_job_id(self.job_name)
            else:
                dbt_job_id = self.job_id
            logging.info("DBT job_id : %s", dbt_job_id)
            self.trigger_job(dbt_job_id)
        else:
            logging.info('Error occured in DBT API while  \
                            Authenticating DBT \
                                credentials :\
                                    %s', conn['status']['user_message'])
            raise AirflowFailException(
                conn['status']['code'], conn['status']['user_message'])

    def authentication(self):
        """DBT Credentials"""
        session = boto3.session.Session()
        ssm_client = session.client('ssm', region_name='us-east-1')
        dbt_token_param = ssm_client.get_parameter(
            Name='/dbt/token', WithDecryption=True)
        token = dbt_token_param.get('Parameter').get('Value')

        dbt_account_param = ssm_client.get_parameter(
            Name='/dbt/account_id', WithDecryption=True)
        dbt_account_value = dbt_account_param.get('Parameter').get('Value')
        account_id = int(dbt_account_value)

        self.token = token
        self.account_id = account_id

        """Retrieve Authentication Token for DBT APIs"""
        try:
            response = requests.get(
                f"{DBT_API_BASE_URL}/",
                headers=self.get_dbt_headers(self.token))
            return response.json()
        except Exception as err:
            logging.error("Error occured while \
                Authenticating DBT credentials : %s", err)
            raise err

    def fetch_job_id(self, dbt_job_name):
        """This function is used to fetch the job id for a given job name"""
        try:
            logging.info("Fetching job Id for \
                DBT job name: %s", dbt_job_name)
            jobs_list = []
            offset = 0
            limit = 100  # Set the limit to 100 or any preferred value

            while True:
                get_response = requests.get(
                    url=f"{DBT_API_BASE_URL}/{self.account_id}/jobs/",
                    headers=self.get_dbt_headers(self.token),
                    params={"limit": limit, "offset": offset}
                )
            # logging.info("fetch_job_id DBT API response : %s", get_response)
                if get_response.status_code == 200:
                    res_body = get_response.json()
                    new_jobs = res_body['data']
                    jobs_list.extend(new_jobs)
                    if len(new_jobs) < limit:
                        break  # No more jobs to fetch
                    offset += limit  # Update offset for next batch
                else:
                    logging.error("Error: Error occurred in DBT API while fetching job list: %s", get_response.content)
                    raise AirflowFailException('Error occurred while fetching jobId')
            get_id = None
            for dbt_job in jobs_list:
                logging.info("Job names retrieved \
                    from DBT API : %s", dbt_job['name'])
                if dbt_job['name'] == dbt_job_name:
                    logging.info("dbt job id: %s", dbt_job['id'])
                    return dbt_job['id']
            if not get_id:
                logging.error('DBT job id not found \
                    for DBT job name: %s', dbt_job_name)
                raise AirflowFailException('Error: Job not found in DBT!!')
        except Exception as err:
            logging.error('Error occured while fetching jobId : %s', err)
            raise err

    def trigger_job(self, dbt_job_id):
        """used to trigger the job"""
        try:
            logging.info("Triggering DBT job with job id: %s", dbt_job_id)
            json_load = {"cause": self.cause, "timeout_seconds_override": self.timeout}
            if self.steps_override is not None:
                for i in range(len(self.steps_override)):
                    pattern_1 = re.compile(r'--vars\s*["]({.*?})["]', re.DOTALL)
                    pattern_2 = re.compile(r'--vars\s*[\']({.*?})[\']', re.DOTALL)
                    match_1 = pattern_1.search(self.steps_override[i])
                    match_2 = pattern_2.search(self.steps_override[i])
                    if match_1:
                        vars_str = match_1.group(1)
                        new_vars_str = vars_str[:-1] + f', "dag_id": {self.dag_id}' + vars_str[-1]
                        new_command = pattern_1.sub(f'--vars \"{new_vars_str}\"', self.steps_override[i])
                        self.steps_override[i] = new_command
                    elif match_2:
                        vars_str = match_2.group(1)
                        new_vars_str = vars_str[:-1] + f', "dag_id": {self.dag_id}' + vars_str[-1]
                        new_command = pattern_2.sub(f"--vars \'{new_vars_str}\'", self.steps_override[i])
                        self.steps_override[i] = new_command
                    else:
                        substring = "--var"
                        if substring not in self.steps_override[i]:
                            self.steps_override[i] = self.steps_override[i] + ''' --vars \'{"dag_id": ''' + self.dag_id + ''' }\' '''
                json_load["steps_override"] = self.steps_override
            logging.info("DBT JSON load %s", str(json_load))
            get_response = requests.post(
                url=f"{DBT_API_BASE_URL}/{self.account_id}/jobs/{dbt_job_id}/" +
                    "run/",
                headers=self.get_dbt_headers(self.token),
                json=json_load)
            logging.info("Trigger DBT job status_code: %s",
                         get_response.status_code)
            logging.info("Trigger DBT job status message: %s",
                         get_response.json()['status']['user_message'])
            logging.info("DBT job run id: %s",
                         get_response.json()['data']['id'])
            if get_response.status_code == 200:
                job_status = self.check_dbt_job_status(
                    get_response.json()['data']['id'])
                logging.info("DBT job status: %s", str(job_status))
                while job_status in (1, 2, 3):
                    logging.info("going to sleep")
                    time.sleep(self.check_interval)
                    job_status = self.check_dbt_job_status(
                        get_response.json()['data']['id'])
                    logging.info("DBT job status: %s", str(job_status))
                if job_status == 20:
                    # Error
                    logging.error('Error occured in DBT \
                        job with jobrun id :\
                            %s', get_response.json()['data']['id'])

                    logging.info('DBT Audit Started when Error occured in DBT')
                    DBT_AUDIT.dbt_audit(get_response.json()[
                                        'data']['id'], self.task_id,
                                        self.dag_id)
                    logging.info('DBT logs ingestion started- job status 20')

                    try:
                        Dbt_logs(self.token, self.account_id,
                                 get_response.json()['data']['id'])
                    except Exception as e:
                        raise e

                    raise AirflowFailException(
                        'Error: Job Failed Failed!')

                elif job_status == 30:
                    # Cancenled or timedout
                    logging.error('DBT job with job run id %s \
                        is either Cancelled or \
                            Timedout', get_response.json()['data']['id'])

                    logging.info(
                        'DBT Audit Started when DBT Job is either Cancelled\
                             or Timeout')
                    DBT_AUDIT.dbt_audit(get_response.json()[
                                        'data']['id'], self.task_id,
                                        self.dag_id)
                    logging.info('DBT logs ingestion started- job status 30')

                    try:
                        Dbt_logs(self.token, self.account_id,
                                 get_response.json()['data']['id'])
                    except Exception as e:
                        raise e

                    raise AirflowFailException(
                        'Error: DBT job is Cancelled or Timedout!')

                logging.info('DBT Audit Started')
                DBT_AUDIT.dbt_audit(get_response.json()[
                                    'data']['id'], self.task_id, self.dag_id)
                logging.info('DBT logs ingestion started- else')

                try:
                    Dbt_logs(self.token, self.account_id,
                             get_response.json()['data']['id'])
                except Exception as e:
                    raise e

            else:
                err = ""
                logging.error('Error occured in \
                    while triggering DBT job : %s', err)
                raise AirflowFailException('Error occured while triggering \
                    DBTjob with job run id : ', dbt_job_id)
        except Exception as err:
            logging.error(err)
            raise err

    def check_dbt_job_status(self, job_run_id):
        """monitoring the job status"""
        logging.info("Checking job status of job run id : %s", job_run_id)

        max_retries = 3
        attempt = 0
        retry_delay = 5

        while attempt <= max_retries:
            try:
                response = requests.get(
                    url=f"{DBT_API_BASE_URL}/{self.account_id}/runs/{job_run_id}/",
                    headers=self.get_dbt_headers(self.token))
                response.raise_for_status()
                logging.info("response of monitor api : %s", response)

                if response.status_code == 200:
                    status = response.json()['data']['status']
                    return status
            except HTTPError:
                status_code = response.status_code
                if 400 <= status_code < 600 and attempt < max_retries - 1:
                    logging.warning(f"received status code {response.status_code} with retry number {attempt}")
                    time.sleep(retry_delay)
                    attempt += 1
                    continue
                logging.error(f"Error: failed to get job status \
                        with status: {response.json()['status']['user_message']}, \
                            and status_code: {response.json()['status']['code']}, \
                                for job run for job_id: \
                                    {response.json()['data']['job_id']}, \
                                        and run_id: \
                                            {response.json()['data']['id']}")
                raise AirflowFailException(
                    f"Error: failed to get job status \
                        with status: {response.json()['status']['user_message']}, \
                            and status_code: {response.json()['status']['code']}, \
                                for job run for job_id: \
                                    {response.json()['data']['job_id']}, \
                                        and run_id: \
                                            {response.json()['data']['id']}")

            except Timeout:
                if attempt < max_retries - 1:
                    attempt += 1
                    logging.warning(f"Request timed out. Attempt {attempt}/{max_retries}. Retrying in {retry_delay} seconds...")
                    time.sleep(retry_delay)
                    continue
                raise Exception("Request timed out after maximum attempts.")

            except ConnectionError:
                raise Exception("Connection error. Please check your connection.")

            except ValueError as e:
                raise Exception(f"Error parsing JSON response: {str(e)}")

            except Exception as e:
                raise Exception(f"Unexpected error: {str(e)}")

    def get_dbt_headers(self, token):
        """Generates header for DBT APIs"""
        return {'Authorization': f'Token {token}',
                'Accept': 'application/json',
                'Content-Type': 'application/json'}
