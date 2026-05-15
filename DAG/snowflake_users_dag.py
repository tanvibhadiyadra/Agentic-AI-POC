####################################################################
# The Airflow Dag is developed to alter the users in snowflake
####################################################################

from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import logging
from custom.common.aws_utility import aws_utility
import pandas as pd
from custom.common.snowflake_utility import get_snowflake_engine
from custom.common.email_alert import email_alert
import smtplib
from airflow.configuration import conf
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.models import Variable
import datetime
from ast import literal_eval
import pytz

default_args = {
    "owner": "data-and-analytics",
    "start_date": datetime.datetime(2023, 11, 6),
    "provide_context": True,
    "retries": 0,
}


dag = DAG(
    dag_id="snowflake_users_modification",
    default_args=default_args,
    schedule_interval='30 16 * * *',
    on_failure_callback=email_alert,
    catchup=False,
    dagrun_timeout=datetime.timedelta(minutes=60),
)


def get_cst_current_time():
    timezone = pytz.timezone('America/Chicago')
    cst_current_time = datetime.datetime.now(timezone)
    return cst_current_time


# get snowflake connection params
def get_snowflake_info():
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/snf_user_management/')
    logging.info("Getting env info")
    env_value = aws_utility.get_param_value(ssm_client, "env")
    env_var = {
        "env": aws_utility.get_param_value(ssm_client, "env"),
        "snf_account": aws_utility.get_param_value(ssm_client, "/users/snowflake/account"),
        "snf_user": ssm_params.get('/snf_user_management/snowflake/user'),
        "snf_role": ssm_params.get('/snf_user_management/snowflake/role'),
    }

    env_var["schema"] = "SNF_MANAGEMENT"

    if env_value == "qa":
        env_var["database"] = "QA_SECURITY"
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value == "prod":
        env_var["database"] = "PROD_SECURITY"
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'
    else:
        env_var["database"] = "DEV_SECURITY"
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'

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
        "snowflake_role": sf_secret["snf_role"]
    })
    return engine, sf_secret


# to disable users
def disable_users(failed_snowflake_queries):
    engine, sf_secret = snowflake_connection()
    users_exceptions_fetch_query = "select user_id from snf_management.users_exception_table where status = 'ACTIVE'"
    users_exceptions_fetch_query = pd.read_sql(users_exceptions_fetch_query, con=engine)
    users_list = tuple(users_exceptions_fetch_query['user_id'].str.lower())
    delete_query = f"DELETE FROM {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT WHERE lower(USER_ID) IN {users_list}"
    delete_query_df = pd.read_sql(delete_query, con=engine)
    logging.info(delete_query_df)

    disable_sql = f"SELECT * FROM {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT WHERE action = 'DISABLE' AND ACTION_STATUS = 'PENDING'"
    disable_sql_df = pd.read_sql(disable_sql, con=engine)

    for index, row in disable_sql_df.iterrows():
        row['user_id'] = row['user_id'].replace(" ", "")
        disable_user_query = f"ALTER USER IF EXISTS {row['user_id']} SET DISABLED = TRUE;"
        update_query = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'DONE', ACTION_TIME = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"

        try:
            # Execute the queries
            pd.read_sql('USE ROLE USERADMIN', con=engine)
            pd.read_sql(disable_user_query, con=engine)

            pd.read_sql('USE ROLE SYSADMIN', con=engine)
            pd.read_sql(update_query, con=engine)

        except Exception:
            # Handle exceptions and log the failed queries
            pd.read_sql('USE ROLE SYSADMIN', con=engine)
            update_query_failed = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'FAILED', ACTION_TIME = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"
            pd.read_sql(update_query_failed, con=engine)

            # Log the failed queries
            failed_snowflake_queries.append(disable_user_query)
            failed_snowflake_queries.append(update_query)
            continue

    logging.info(f"Failed Snowflake Queries: {failed_snowflake_queries}")

    return failed_snowflake_queries


# create user query
def create_users(failed_snowflake_queries):
    engine, sf_secret = snowflake_connection()
    pd.read_sql('USE ROLE SYSADMIN', con=engine)
    create_sql = f"SELECT * FROM {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT WHERE action = 'CREATE' and ACTION_STATUS in ('PENDING','FAILED')"
    create_sql_df = pd.read_sql(create_sql, con=engine)

    for index, row in create_sql_df.iterrows():
        row['email'] = row['email'].replace("'", "''")
        row['user_id'] = row['user_id'].replace(" ", "")

        pd.read_sql('USE ROLE USERADMIN', con=engine)
        create_user_query = f"CREATE OR REPLACE USER {row['user_id']} LOGIN_NAME = '{row['email']}', EMAIL = '{row['email']}', DEFAULT_SECONDARY_ROLES = (), TYPE = PERSON;"
        role = row["default_role"]

        grant_role_user = f"GRANT ROLE {role} TO USER {row['user_id']}"
        alter_user_default_role = f"ALTER USER {row['user_id']} SET DEFAULT_ROLE = '{role}'"
        grant_custom_role = None
        if row["other_role"]:
            grant_custom_role = f"GRANT ROLE {row['other_role']} TO USER {row['user_id']}"

        update_query = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'DONE', Action_time = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"
        set_default_warehouse_query = f"ALTER USER {row['user_id']} SET DEFAULT_WAREHOUSE = \'{row['default_warehouse']}\';"
        set_query_tag_query = f"ALTER USER {row['user_id']} SET QUERY_TAG = '{{\"team\": \"{row['associated_team']}\", \"department\": \"{row['ad_department']}\", \"user\": \"{row['user_id']}\"}}';"
        try:
            # Execute the queries
            pd.read_sql('USE ROLE USERADMIN', con=engine)
            pd.read_sql(create_user_query, con=engine)

        except Exception:
            # Handle exceptions and log the failed queries
            pd.read_sql('USE ROLE SYSADMIN', con=engine)
            update_query_failed = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'FAILED', ACTION_TIME = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"
            pd.read_sql(update_query_failed, con=engine)

            # Log the failed queries
            failed_snowflake_queries.append(create_user_query)

        try:
            pd.read_sql('USE ROLE SECURITYADMIN', con=engine)
            pd.read_sql(grant_role_user, con=engine)
            pd.read_sql(alter_user_default_role, con=engine)

        except Exception:
            # Handle exceptions and log the failed queries
            pd.read_sql('USE ROLE SYSADMIN', con=engine)
            update_query_failed = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'FAILED', ACTION_TIME = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"
            pd.read_sql(update_query_failed, con=engine)

            failed_snowflake_queries.append(grant_role_user)

        try:
            if grant_custom_role:
                pd.read_sql('USE ROLE SECURITYADMIN', con=engine)
                pd.read_sql(grant_custom_role, con=engine)

        except Exception:
            # Handle exceptions and log the failed queries
            pd.read_sql('USE ROLE SYSADMIN', con=engine)
            update_query_failed = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'FAILED', ACTION_TIME = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"
            pd.read_sql(update_query_failed, con=engine)

            failed_snowflake_queries.append(grant_custom_role)

        try:
            pd.read_sql('USE ROLE SECURITYADMIN', con=engine)
            pd.read_sql(set_default_warehouse_query, con=engine)

        except Exception:
            pd.read_sql('USE ROLE SYSADMIN', con=engine)
            update_query_failed = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'FAILED', ACTION_TIME = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"
            pd.read_sql(update_query_failed, con=engine)

            failed_snowflake_queries.append(set_default_warehouse_query)

        try:
            pd.read_sql('USE ROLE SECURITYADMIN', con=engine)
            pd.read_sql(set_query_tag_query, con=engine)
            pd.read_sql('USE ROLE SYSADMIN', con=engine)
            pd.read_sql(update_query, con=engine)

        except Exception:
            pd.read_sql('USE ROLE SYSADMIN', con=engine)
            update_query_failed = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'FAILED', ACTION_TIME = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"
            pd.read_sql(update_query_failed, con=engine)

            failed_snowflake_queries.append(set_query_tag_query)

    logging.info(f"Failed Snowflake Queries: {failed_snowflake_queries}")

    return failed_snowflake_queries


# modify users function
def modify_users(failed_snowflake_queries=None):
    engine, sf_secret = snowflake_connection()
    pd.read_sql('USE ROLE SYSADMIN', con=engine)
    update_default_role_sql = f"SELECT * FROM {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT WHERE action = 'ALTER' and action_status = 'PENDING';"
    update_default_role_sql_df = pd.read_sql(update_default_role_sql, con=engine)
    failed_query = False

    for index, row in update_default_role_sql_df.iterrows():
        set_default_warehouse_query = None
        if row['default_warehouse']:
            set_default_warehouse_query = f"ALTER USER {row['user_id']} SET DEFAULT_WAREHOUSE = \'{row['default_warehouse']}\';"
        alter_user_default_role_query = None
        alter_user_default_role = None
        if row['default_role']:
            alter_user_default_role_query = f"GRANT ROLE {row['default_role']} TO USER {row['user_id']};"
            alter_user_default_role = f"ALTER USER {row['user_id']} SET DEFAULT_ROLE = '{row['default_role']}';"
        alter_user_other_role_query = None
        if row['other_role']:
            alter_user_other_role_query = f"GRANT ROLE {row['other_role']} TO USER {row['user_id']};"

        command = f"Show grants to user {row['user_id']}"
        current_roles_df = pd.read_sql(command, con=engine)
        current_roles = current_roles_df['role'].values

        try:
            revoke_query = None
            for i in current_roles:
                if i not in ['SYSADMIN', 'ACCOUNTADMIN']:
                    revoke_query = f"REVOKE ROLE {i} FROM USER {row['user_id']};"
                    pd.read_sql("USE ROLE SECURITYADMIN", con=engine)
                    if revoke_query:
                        pd.read_sql(revoke_query, con=engine)
        except Exception:
            failed_query = True
            failed_snowflake_queries.append(revoke_query)

        try:
            if alter_user_default_role_query:
                pd.read_sql(alter_user_default_role_query, con=engine)
                pd.read_sql(alter_user_default_role, con=engine)
        except Exception:
            failed_query = True
            failed_snowflake_queries.append(alter_user_default_role_query)

        try:
            if alter_user_default_role:
                pd.read_sql(alter_user_default_role, con=engine)
                pd.read_sql(alter_user_default_role, con=engine)
        except Exception:
            failed_query = True
            failed_snowflake_queries.append(alter_user_default_role)

        try:
            if set_default_warehouse_query:
                pd.read_sql(set_default_warehouse_query, con=engine)
        except Exception:
            failed_query = True
            failed_snowflake_queries.append(set_default_warehouse_query)

        try:
            if alter_user_other_role_query:
                pd.read_sql(alter_user_other_role_query, con=engine)
        except Exception:
            failed_query = True
            failed_snowflake_queries.append(alter_user_other_role_query)

        if failed_query:
            pd.read_sql("USE ROLE SYSADMIN", con=engine)
            update_query_failed = f"UPDATE {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT SET ACTION_STATUS = 'FAILED', ACTION_TIME = '{get_cst_current_time()}' WHERE user_id = '{row['user_id']}'"
            pd.read_sql(update_query_failed, con=engine)

    logging.info(f"Failed Snowflake Queries: {failed_snowflake_queries}")

    return failed_snowflake_queries


def style_dataframe(df: pd.DataFrame) -> str:
    """Returns a styled HTML table from a DataFrame."""
    if df.empty:
        return "<p style='font-style: italic;'>No records available</p>"

    styled_html = df.to_html(
        index=False,
        border=0,
        justify='left',
        classes='styled-table'
    )
    return styled_html


def sql_script_alerts(failed_snowflake_queries):
    obj = _get_smtp_obj()
    msg = MIMEMultipart()

    emails = Variable.get('snf_users_alerts_to', default_var="")
    emails_list = literal_eval(emails)
    msg['To'] = ", ".join(emails_list)

    # Replace with the recipient's email address
    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")

    failed_queries = pd.DataFrame({"Failed Queries": failed_snowflake_queries})
    html_table = style_dataframe(failed_queries)

    smtp_body = f"""
    <html>
        <head></head>
        <body>{html_table}</body>
    </html>
    """
    msg["Subject"] = "Failed Snowflake Queries"
    # Attach the email message body as a MIME text object to the email
    msg["X-Priority"] = "2"
    msg.attach(MIMEText(smtp_body, "html"))

    obj.sendmail(to_addrs=emails_list, from_addr=smtp_from, msg=msg.as_string())

    logging.info("Email sent successfully")
    obj.quit()


def run_sql_scripts():
    failed_snowflake_queries = []
    exec_func_values = Variable.get("snowflake_users_exec_query")
    exec_func = literal_eval(exec_func_values)
    logging.info(exec_func)
    logging.info(failed_snowflake_queries)
    for i in range(0, len(exec_func)):
        logging.info(exec_func[i])
        if exec_func[i] == "create_users":
            logging.info("creating snowflake_users")
            failed_snowflake_queries = create_users(failed_snowflake_queries)
        elif exec_func[i] == "disable_users":
            logging.info("disabling snowflake_users")
            failed_snowflake_queries = disable_users(failed_snowflake_queries)
        elif exec_func[i] == "modify_users":
            failed_snowflake_queries = modify_users(failed_snowflake_queries)

    logging.info("failed snowflake queries: %s", failed_snowflake_queries)

    if failed_snowflake_queries:
        logging.info("sending mail to DCS Team")
        sql_script_alerts(failed_snowflake_queries)
        raise Exception("Failed to execute some of the sql commands")
    return None


def _get_smtp_obj():
    smtp_host = conf.get("smtp", "SMTP_HOST")
    smtp_port = conf.getint("smtp", "SMTP_PORT")
    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")
    smtp_pwd = conf.get("smtp", "SMTP_PASSWORD")
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def get_pending_users(engine, sf_secret, action):
    sql = f"""
        SELECT user_id, email, action
        FROM {sf_secret['database']}.{sf_secret['schema']}.SNF_USER_MANAGEMENT
        WHERE action = '{action}' AND ACTION_STATUS = 'PENDING'
    """
    df = pd.read_sql(sql, con=engine)
    return df


def build_email_body(exec_func, create_sql_df, disable_sql_df, update_sql_df):
    """Generates a polished HTML body for the Snowflake provisioning report."""
    exec_func_str = Variable.get("snowflake_users_exec_query")
    exec_func = literal_eval(exec_func_str)

    body = """
    <html>
    <head>
        <style>
            body {
                font-family: Arial, sans-serif;
                color: #333;
                padding: 10px;
            }
            h2 {
                text-align: center;
                color: #2F4F4F;
            }
            .styled-table {
                border-collapse: collapse;
                margin: 10px 0;
                font-size: 16px;
                width: 100%;
                border: 1px solid #ccc;
            }
            .styled-table th, .styled-table td {
                border: 1px solid #ccc;
                padding: 8px 12px;
                text-align: left;
            }
            .styled-table th {
                background-color: #f2f2f2;
                font-weight: bold;
            }
            .section-title {
                font-size: 16px;
                margin-top: 20px;
                font-weight: bold;
                color: #1A5276;
            }
            .summary {
                margin-top: 20px;
                font-weight: bold;
            }
            .signature {
                font-family: Arial, sans-serif;
                font-size: 15px;
                color: #333;
                margin-top: 20px;
                text-align: left;
            }
        </style>
    </head>
    <body>
        <h2>Snowflake User Provisioning Report</h2>
        <ul>
    """

    total = 0
    actions = {
        "create_users": ("Created", create_sql_df),
        "disable_users": ("Disabled", disable_sql_df),
        "modify_users": ("Updated", update_sql_df),
    }

    for action_key in exec_func:
        label, df = actions.get(action_key, (None, None))
        if label is None:
            continue
        count = len(df)
        total += count
        if len(df) != 0:
            body += f"""
                <li class="section-title">{label}: Number of Users {label.lower()} are: {count}</li>
                {style_dataframe(df)}
            """

    body += f"""
        </ul>
        <p class="summary">Total Users affected are: <strong>{total}</strong></p>
        <div class="signature">Regards,<br>DCS Team</br></div>
    </body>
    </html>
    """
    return body, total


def get_alert_recipients(create_df, disable_df, update_df):
    alert_to = Variable.get('snf_users_alerts_to', default_var="")
    recipients = literal_eval(alert_to)
    all_users = Variable.get('snf_users_emails_type', default_var=None)
    if all_users == 'ALL':
        recipients += list(create_df['email']) + list(update_df['email'])
    logging.info(recipients)
    return recipients


def send_email(recipients, body, smtp_from, obj):
    msg = MIMEMultipart()
    msg["Subject"] = "Snowflake User Provisioning Report"
    msg["From"] = smtp_from
    msg["To"] = ", ".join(recipients)
    msg.attach(MIMEText(body, "html"))
    obj.sendmail(to_addrs=recipients, from_addr=smtp_from, msg=msg.as_string())
    logging.info("Email sent successfully")


def users_email_alert():
    engine, sf_secret = snowflake_connection()
    smtp_obj = _get_smtp_obj()
    smtp_from = conf.get("smtp", "SMTP_MAIL_FROM")

    create_df = get_pending_users(engine, sf_secret, "CREATE")
    disable_df = get_pending_users(engine, sf_secret, "DISABLE")
    update_df = get_pending_users(engine, sf_secret, "UPDATE")

    exec_funcs = Variable.get("snowflake_users_exec_query", "").split(',')

    body, total_users = build_email_body(exec_funcs, create_df, disable_df, update_df)

    recipients = get_alert_recipients(create_df, disable_df, update_df)

    if total_users > 0 and recipients:
        send_email(recipients, body, smtp_from, smtp_obj)

    smtp_obj.quit()


snowflake_users_alert = PythonOperator(
    task_id="snowflake_users_mail",
    python_callable=users_email_alert,
    provide_context=True,
    dag=dag,
)


execute_sql_statements = PythonOperator(
    task_id="execute_sql_statements",
    python_callable=run_sql_scripts,
    provide_context=True,
    dag=dag,
)


snowflake_users_alert
