from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import logging
from custom.common.aws_utility import aws_utility
import pandas as pd
from custom.common.snowflake_utility import get_snowflake_engine
from custom.common.email_alert import email_alert
import datetime
from azure.identity.aio import ClientSecretCredential
from msgraph import GraphServiceClient
import asyncio
from custom.common.snowflake_audit import snowflake_audit
from airflow.models import Variable
from ast import literal_eval
import pytz


default_args = {
    "owner": "data-and-analytics",
    "start_date": datetime.datetime(2024, 6, 3),
    "provide_context": True,
    "retries": 1,
}


dag = DAG(
    dag_id="snowflake-sso-azure-pipeline",
    default_args=default_args,
    schedule_interval="30 14 * * *",
    on_failure_callback=email_alert,
    catchup=False,
)


def get_cst_current_time():
    timezone = pytz.timezone('America/Chicago')
    cst_current_time = datetime.datetime.now(timezone)
    return cst_current_time


# get snowflake connection params
def get_snowflake_info():

    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    logging.info("Getting env info")
    env_value = aws_utility.get_param_value(ssm_client, "env")

    env_var = {
        "env": env_value,
        "snf_account": ssm_params.get('/users/snowflake/account'),
        "snf_user": ssm_params.get('/users/snowflake/account/user')
    }

    if env_value == "qa":
        env_var["database"] = "QA_SECURITY"
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value == "prod":
        env_var["database"] = "PROD_SECURITY"
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'
    else:
        env_var["database"] = "DEV_SECURITY"
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'

    env_var["schema"] = "SNF_MANAGEMENT"
    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"

    return env_var


def snowflake_connection():
    sf_secret = get_snowflake_info()
    engine = get_snowflake_engine({
        "snowflake_user": sf_secret["snf_user"],
        "account": sf_secret["snf_account"],
        "warehouse": sf_secret["warehouse"],
        "database": sf_secret["database"],
        "schema": sf_secret["schema"],
        "snowflake_role": sf_secret["role"]
    })
    return engine, sf_secret['env']


# connect to msgraph using service principal
def azure_msgraph_connect():

    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/azure/')

    client_id = ssm_params.get('/users/azure/client_id')

    client_secret = ssm_params.get('/users/azure/client_secret')

    tenant_id = ssm_params.get('/users/azure/tenant_id')

    try:

        credentials = ClientSecretCredential(tenant_id, client_id, client_secret)

        scopes = ["https://graph.microsoft.com/.default"]

        graph_client = GraphServiceClient(credentials, scopes)

    except Exception as e:
        logging.error(f"failed to connect azure with error {e}")
        raise

    return graph_client


# asynchronous function used here, because ms-graph uses asynchronous API by default.
async def fetch_az_group_data():
    try:
        graph_client = azure_msgraph_connect()
        group_ids = literal_eval(Variable.get('snf_azure_sso_group_id'))

        data = {}
        logging.info(group_ids)

        for i in group_ids:
            logging.info(i)
            members = await graph_client.groups.by_group_id(i).members.get()
            logging.info(i, len(members.value))
            if members:
                logging.info(len(members.value))
                for member in members.value:
                    data.setdefault("DISPLAYNAME", []).append(member.display_name)
                    data.setdefault("USERPRINCIPALNAME", []).append(member.user_principal_name)
                    data.setdefault("FIRSTNAME", []).append(member.given_name)
                    data.setdefault("LASTNAME", []).append(member.surname)
                    data.setdefault("DEPARTMENT", []).append(None)
                    data.setdefault("JOB_CODE", []).append(None)
                    data.setdefault("JOBTITLE", []).append(member.job_title)

            # iterate over result batches > 100 rows
            while members is not None and members.odata_next_link is not None:
                members = await graph_client.groups.by_group_id(id).members.with_url(members.odata_next_link).get()
                if members:
                    logging.info(len(members.value))
                    logging.info("########## Members:")
                    for member in members.value:
                        data.setdefault("DISPLAYNAME", []).append(member.display_name)
                        data.setdefault("USERPRINCIPALNAME", []).append(member.user_principal_name)
                        data.setdefault("FIRSTNAME", []).append(member.given_name)
                        data.setdefault("LASTNAME", []).append(member.surname)
                        data.setdefault("DEPARTMENT", []).append(None)
                        data.setdefault("JOB_CODE", []).append(None)
                        data.setdefault("JOBTITLE", []).append(member.job_title)
        snf_ad_group_df = pd.DataFrame(data)
        snf_ad_group_df = snf_ad_group_df.drop_duplicates(ignore_index=True)

    except Exception as e:
        logging.error(f"Failed to fetch the snowflake_sso_group data with error {e}")
        raise

    return snf_ad_group_df


# Fetching Snowflake SSO group data and loading it to snowflake
def snf_ad_group_load():

    try:
        snf_ad_group_df = asyncio.run(fetch_az_group_data())
        engine, env = snowflake_connection()

        connection = engine.connect()
        snf_audit = snowflake_audit()

        snf_audit.start_audit(
            connection,
            "SNOWFLAKE_AD_IMPORT",
            "IH_HR_AD_DATA",
            dag.dag_id,
            "snf_azure_grp_data_load",
        )

        # loading department name to azure table
        hr_data_users_fetch_query = f"select JOB_PROFILE_ID AS JOB_CODE, WORK_EMAIL, HOME_DEPARTMENT, BUSINESS_TITLE from {env}_CZ.HUMAN_RESOURCE_ANALYSIS.WORKDAY_CENSUS"
        hr_data_users = connection.execute(hr_data_users_fetch_query)
        wd_rows = hr_data_users.fetchall()
        wd_columns = hr_data_users.keys()
        hr_data_users_df = pd.DataFrame(wd_rows, columns=wd_columns)

        hr_data_users_df["work_email"] = hr_data_users_df["work_email"].str.lower()

        department = None
        for _, row in snf_ad_group_df.iterrows():
            department_df = hr_data_users_df[hr_data_users_df['work_email'] == row['USERPRINCIPALNAME']]
            if len(department_df) > 0:
                department = department_df['home_department'].iloc[0]
                job_code = department_df['job_code'].iloc[0]

            else:
                department_df = hr_data_users_df[hr_data_users_df['business_title'] == row['JOBTITLE']]
                if len(department_df) > 0:
                    department = department_df['home_department'].iloc[0]
                    job_code = department_df['job_code'].iloc[0]

            row["DEPARTMENT"] = department
            row["JOB_CODE"] = job_code

        cst_current_time = get_cst_current_time()
        snf_ad_group_df['INSERT_DATETIME'] = cst_current_time
        connection.execute("BEGIN")
        connection.execute("TRUNCATE TABLE IF EXISTS IH_HR_AD_DATA.SNOWFLAKE_AD_IMPORT")
        connection.execute("COMMIT")
        table_name = "SNOWFLAKE_AD_IMPORT"
        schema = "IH_HR_AD_DATA"

        snf_ad_group_df.to_sql(table_name, engine, schema, if_exists="append", index=False)
        snf_audit.s3_success_audit(len(snf_ad_group_df))

    except Exception as e:
        logging.error("Error in loading to snowflake table")
        snf_audit.end_failure_audit(e)
        raise

    return snf_ad_group_df


def clean_string(value):
    cleaned_value = value.replace("'", "").replace('"', "").replace("-", "_").replace(" ", "_")
    return cleaned_value


def prepare_disable_users(
    snowflake_users_df, azure_users_df, hr_data_users_df, exist_pending_emails_df, exception_users_ids, engine
):
    disable_data = []
    json_array = []
    table_name = "snf_user_management"
    existing_pending_emails = exist_pending_emails_df[exist_pending_emails_df['action'] == 'DISABLE']['email'].values

    for _, row in snowflake_users_df.iterrows():
        login_name = row["login_name"]
        user_id = row['name']

        if login_name not in hr_data_users_df['work_email'].values or login_name not in azure_users_df['userprincipalname'].values:
            if user_id not in exception_users_ids and login_name not in existing_pending_emails:
                department_df = hr_data_users_df[hr_data_users_df['work_email'] == login_name]
                department = department_df['home_department'].iloc[0] if not department_df.empty else None

                disable_data.append({
                    "USER_ID": user_id,
                    "AD_DEPARTMENT": department,
                    "AD_FIRST_NAME": row["first_name"],
                    "AD_LAST_NAME": row["last_name"],
                    "EMAIL": login_name,
                    "HR_DEPARTMENT": None,
                    "HR_FIRST_NAME": None,
                    "HR_LAST_NAME": None,
                    "ACTION": "DISABLE",
                    "ACTION_STATUS": "PENDING",
                    "JOBTITLE": None,
                    "ASSOCIATED_TEAM": None,
                    "DEFAULT_ROLE": None,
                    "OTHER_ROLE": None,
                    "DEFAULT_WAREHOUSE": None
                })

                json_array.append({
                    "Department": department,
                    "email": login_name,
                    "Action": "DISABLE",
                })
    disable_df = pd.DataFrame(disable_data)
    cst_current_time = get_cst_current_time()
    disable_df['EVENT_TIME'] = cst_current_time
    disable_df.to_sql(table_name, engine, if_exists='append', index=False)
    return disable_df


def prepare_create_users(
    snowflake_users_df, azure_users_df, hr_data_users_df, exist_pending_emails_df, roles_df, engine
):
    table_name = "snf_user_management"
    create_data = []
    json_array = []
    default_role = None
    custom_role = None
    team = None
    default_warehouse = None

    existing_pending_emails = exist_pending_emails_df[exist_pending_emails_df['action'] == 'CREATE']['email'].values
    hr_data_users_emails_list = hr_data_users_df['work_email'].values

    for _, row in azure_users_df.iterrows():
        login_name = row["userprincipalname"]

        if "'" in login_name:
            login_name = login_name.replace("'", "''")

        if login_name not in snowflake_users_df["login_name"].values and login_name not in existing_pending_emails:
            if login_name in hr_data_users_emails_list:
                displayname = clean_string(row['displayname'])

                roles_df = roles_df[roles_df['job_code'] == row['job_code']]
                if len(roles_df) > 0:
                    default_role = roles_df['default_role'].iloc[0]
                    custom_role = roles_df['other_role'].iloc[0]
                    team = roles_df['team'].iloc[0]
                    default_warehouse = roles_df['default_warehouse'].iloc[0]

                if len(roles_df) == 0:
                    if row["department"].lower() == "technology":
                        if row["jobtitle"].lower().find('data') != -1:
                            team = "ED"
                            default_role = 'ED_PROD_ROLE'
                            default_warehouse = 'ED_XS_WAREHOUSE'
                        else:
                            team = "Engineering"
                            default_role = 'ENGG_PROD_ROLE'
                            default_warehouse = 'ENGG_XS_WAREHOUSE'
                    else:
                        team = "Business"
                        default_role = 'ANALYST_PROD_ROLE'
                        default_warehouse = 'BUSINESS_XS_WAREHOUSE'

                create_data.append({
                    "USER_ID": displayname,
                    "AD_DEPARTMENT": row["department"],
                    "AD_FIRST_NAME": row["firstname"],
                    "AD_LAST_NAME": row["lastname"],
                    "EMAIL": login_name,
                    "HR_DEPARTMENT": "",
                    "HR_FIRST_NAME": "",
                    "HR_LAST_NAME": "",
                    "ACTION": "CREATE",
                    "ACTION_STATUS": "PENDING",
                    "JOBTITLE": row["jobtitle"],
                    "JOB_CODE": row["job_code"],
                    "ASSOCIATED_TEAM": team,
                    "DEFAULT_ROLE": default_role,
                    "OTHER_ROLE": custom_role,
                    "DEFAULT_WAREHOUSE": default_warehouse
                })

                json_array.append({
                    "Department": row["department"],
                    "email": login_name,
                    "Action": "CREATE",
                })
    create_df = pd.DataFrame(create_data)
    cst_current_time = get_cst_current_time()
    create_df['EVENT_TIME'] = cst_current_time
    create_df.to_sql(table_name, engine, if_exists="append", index=False)
    return create_data


def remove_exception_users_data(cursor, exception_users_ids):
    # Delete exceptions from database if provided
    if exception_users_ids:

        exception_ids_tuple = tuple(exception_users_ids)
        delete_script = (
            f"DELETE FROM snf_management.snf_user_management WHERE lower(user_id) IN {exception_ids_tuple}"
        )
        cursor.execute(delete_script)


def handle_incorrect_loaded_data(snowflake_users_df, azure_users_df, hr_data_users_df, exist_pending_emails, cursor, exception_users_ids):
    error_loaded_data = []
    unusual_emails_list = []

    # Check for incorrect data and unusual emails
    for _, row in snowflake_users_df.iterrows():
        if (
            row["login_name"] in azure_users_df["userprincipalname"].values and
            row["login_name"] in hr_data_users_df["work_email"].values and
            row["login_name"] in exist_pending_emails
        ):

            if "'" in row["login_name"]:
                wd_email = row["login_name"].replace("'", "''")
                unusual_emails_list.append(wd_email)
            else:
                error_loaded_data.append(row["login_name"])

    # Handle error-loaded data
    if error_loaded_data:
        error_loaded_data_tuple = tuple(error_loaded_data)
        delete_script = (
            f"DELETE FROM snf_management.snf_user_management WHERE lower(email) IN {error_loaded_data_tuple}"
        )
        cursor.execute(delete_script)

    # Handle unusual emails
    if unusual_emails_list:
        for i in unusual_emails_list:
            delete_script = f"Delete from snf_management.snf_user_management where lower(email) in ('{i}')"


def snowflake_user_provisioning():
    try:
        # Establish Snowflake connection
        engine, env = snowflake_connection()
        cursor = engine.connect()

        # Start Snowflake audit
        snf_audit = snowflake_audit()
        snf_audit.start_audit(
            cursor,
            "snf_user_management",
            "snf_management",
            dag.dag_id,
            "snf-users-table-load",
        )

        # Fetch data from different sources
        azure_users_df = fetch_azure_users(cursor, env)
        snowflake_users_df = fetch_snowflake_users(cursor, env)
        hr_data_users_df = fetch_hr_data_users(cursor, env)
        exist_pending_emails_df = fetch_pending_emails(cursor, env)
        exception_users_ids = fetch_exception_users(cursor, env)
        logging.info(exception_users_ids)
        roles_fetch_df = fetch_roles(cursor, env)

        azure_users_df["userprincipalname"] = azure_users_df["userprincipalname"].str.lower()
        hr_data_users_df["work_email"] = hr_data_users_df["work_email"].str.lower()
        snowflake_users_df["login_name"] = snowflake_users_df["login_name"].str.lower()
        snowflake_users_df["name"] = snowflake_users_df["name"].str.lower()
        exist_pending_emails_df['email'] = exist_pending_emails_df['email'].str.lower()

        # This function is developed to delete incorrectly loaded data, but is not required now
        # handle_incorrect_loaded_data(snowflake_users_df, azure_users_df, hr_data_users_df, exist_pending_emails, cursor, exception_users_ids)

        disable_users_df = prepare_disable_users(snowflake_users_df, azure_users_df, hr_data_users_df, exist_pending_emails_df, exception_users_ids, engine)
        create_users_df = prepare_create_users(snowflake_users_df, azure_users_df, hr_data_users_df, exist_pending_emails_df, roles_fetch_df, engine)
        remove_exception_users_data(cursor, exception_users_ids)

        snf_audit.s3_success_audit(len(disable_users_df)+len(create_users_df))

    except Exception as e:
        logging.error("Error in loading data to snf_user_management table")
        snf_audit.end_failure_audit(e)
        raise


def fetch_azure_users(cursor, env):
    query = "SELECT DisplayName, USERPRINCIPALNAME, FirstName, LastName, Department, Jobtitle, Job_code FROM IH_HR_AD_DATA.snowflake_AD_import"
    azure_users = cursor.execute(query)
    rows = azure_users.fetchall()
    columns = azure_users.keys()
    return pd.DataFrame(rows, columns=columns)


def fetch_snowflake_users(cursor, env):
    query = "SELECT DISTINCT NAME, LOGIN_NAME, DEFAULT_ROLE, FIRST_NAME, LAST_NAME FROM SNOWFLAKE.ACCOUNT_USAGE.USERS where disabled = false and deleted_on is null"
    snowflake_users = cursor.execute(query)
    rows = snowflake_users.fetchall()
    columns = snowflake_users.keys()
    return pd.DataFrame(rows, columns=columns)


def fetch_hr_data_users(cursor, env):
    query = f"select JOB_PROFILE_ID AS JOB_CODE, WORK_EMAIL, HOME_DEPARTMENT, LEGAL_FIRST_NAME, LEGAL_LAST_NAME from {env}_CZ.HUMAN_RESOURCE_ANALYSIS.WORKDAY_CENSUS where position_status != 'Terminated'"
    hr_data_users = cursor.execute(query)
    rows = hr_data_users.fetchall()
    columns = hr_data_users.keys()
    return pd.DataFrame(rows, columns=columns)


def fetch_pending_emails(cursor, env):
    query = "select EMAIL, ACTION, ACTION_STATUS from SNF_MANAGEMENT.SNF_USER_MANAGEMENT where action_status = 'PENDING'"
    roles = cursor.execute(query)
    rows = roles.fetchall()
    columns = roles.keys()
    return pd.DataFrame(rows, columns=columns)


def fetch_exception_users(cursor, env):
    query = "select user_id from snf_management.users_exception_table where status = 'ACTIVE'"
    exception_users = cursor.execute(query)
    return [row[0].lower() for row in exception_users.fetchall()]


def fetch_roles(cursor, env):
    query = "select * from SNF_MANAGEMENT.DEFAULT_RBAC_ROLES"
    roles = cursor.execute(query)
    rows = roles.fetchall()
    columns = roles.keys()
    return pd.DataFrame(rows, columns=columns)


snf_ad_group_load_task = PythonOperator(
    task_id="snf-azure-grp-data-load",
    python_callable=snf_ad_group_load,
    dag=dag
)

snowflake_users_table_task = PythonOperator(
    task_id="snf-users-table-load",
    python_callable=snowflake_user_provisioning,
    dag=dag
)

snf_ad_group_load_task >> snowflake_users_table_task
