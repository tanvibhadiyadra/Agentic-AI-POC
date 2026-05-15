####################################################################
# The Airflow DAG is used to ingest HR data to snowflake table
# DAG is Scheduled at 2:00 PM UTC or 9:00 AM CDT
####################################################################

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import logging
import boto3
import pandas as pd
from custom.common.snowflake_utility import get_snowflake_engine
from custom.common.email_alert import email_alert
from custom.common.snowflake_audit import snowflake_audit
from airflow.models import Variable
from custom.common.aws_utility import aws_utility


default_args = {
    "owner": "data-and-analytics",
    "start_date": datetime(2022, 5, 16),
    "provide_context": True,
    "retries": 0,
}


dag = DAG(
    dag_id="daily-HR-data-ingestion",
    default_args=default_args,
    schedule_interval="0 14 * * *",
    on_failure_callback=email_alert,
    catchup=False,
    dagrun_timeout=timedelta(minutes=60),
)


# get snowflake connection params
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')
    logging.info("Getting env info")
    env_value = Variable.get("env")
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    env_var = {
        "env": env_value,
        "snf_account": ssm_params.get('/users/snowflake/account'),
        "snf_user": ssm_params.get('/users/snowflake/account/user')
    }

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    env_var["schema"] = "IH_HR_AD_DATA"

    if env_value == "qa":
        env_var["database"] = "QA_SECURITY"
    elif env_value == "prod":
        env_var["database"] = "PROD_SECURITY"
    else:
        env_var["database"] = "DEV_SECURITY"

    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"
    return env_var


# reading file and ingesting to snowflake
def read_csv_from_s3():

    sf_secret = get_snowflake_info()
    # env_param = client.get_parameter(Name="env", WithDecryption=True)
    # env_value = env_param.get("Parameter").get("Value")

    engine = get_snowflake_engine({
        "snowflake_user": sf_secret["snf_user"],
        "account": sf_secret["snf_account"],
        "warehouse": sf_secret["warehouse"],
        "database": sf_secret["database"],
        "schema": sf_secret["schema"],
        "snowflake_role": sf_secret["role"]
    })

    env = sf_secret["env"]

    try:
        today_date = datetime.now()
        today_date = today_date.strftime("%Y%m%d")
        s3_client = boto3.client("s3")
        bucket_name = "datalake-data-and-analytics-" + env + "-invh"
        object_key = "network-drive/WD_Full_daily/WD_Full_Daily_Census_" + today_date + ".csv"
        response = s3_client.get_object(Bucket=bucket_name, Key=object_key)
        column_names = [
            "POSITION_ID",
            "COMPANY_ID",
            "EMPLOYEE_ID",
            "UNIVERSAL_ID",
            "POSITION_STATUS",
            "WORKER_TYPE",
            "ORIGINAL_HIRE_DATE",
            "CURRENT_HIRE_DATE",
            "CONTINUOUS_SERVICE_DATE",
            "TERMINATION_DATE",
            "CONTRACT_END_DATE",
            "LEGAL_LAST_NAME",
            "SOCIAL_SUFFIX",
            "LEGAL_FIRST_NAME",
            "PREFERRED_FIRST_NAME",
            "COST_CENTER_ID",
            "HOME_DEPARTMENT",
            "BUSINESS_UNIT_CODE",
            "COST_CENTER",
            "JOB_CODE",
            "JOB_PROFILE",
            "BUSINESS_TITLE",
            "MANAGER_EMPLOYEE_ID",
            "MANAGER_NAME",
            "MANAGERS_JOB_PROFILE",
            "LOCATION_CODE",
            "WORK_PHONE",
            "LOCATION",
            "WORK_EMAIL",
            "WORK_MOBILE_PHONE",
            "IS_MANAGER",
        ]
        df = pd.read_csv(
            response.get("Body"), names=column_names, index_col=None, skiprows=1
        )
        connection = engine.connect()
        logging.info("connection established")

        # start audit and insertion
        s = snowflake_audit()
        s.start_audit(
            connection,
            "WD_FULL_CENSUS_DAILY",
            sf_secret["schema"],
            dag.dag_id,
            "load_data_to_snowflake",
        )
        connection.execute("BEGIN")
        connection.execute("TRUNCATE TABLE IF EXISTS WD_FULL_CENSUS_DAILY")
        connection.execute("COMMIT")
        df.to_sql("WD_FULL_CENSUS_DAILY", con=engine, if_exists="append", index=False)
        s.s3_success_audit(len(df))
        connection.close()
    except Exception as err:
        s.end_failure_audit(err)
        raise (err)


load_data_snowflake = PythonOperator(
    task_id="load_data_to_snowflake",
    python_callable=read_csv_from_s3,
    provide_context=True,
    dag=dag
)

load_data_snowflake
