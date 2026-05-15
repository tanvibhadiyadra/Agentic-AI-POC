from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert
from datetime import timedelta
import airflow.utils.dates
import boto3
import pandas as pd
from airflow.configuration import conf
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import smtplib
import logging
from airflow.models import Variable
from decimal import Decimal


default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 1
}

dag = DAG(
    'snowflake-usage-cost-report',
    default_args=default_args,
    catchup=False,
    schedule_interval='30 00 * * *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    on_failure_callback=email_alert
)


def clean_text(text):
    if isinstance(text, str):
        text = text.encode('utf-8').decode('unicode_escape')
        return text.strip('"')
    return text


def get_snowflake_info(ssm_client):
    env_value = Variable.get("env")
    snf_acc_param = ssm_client.get_parameter(
        Name='/users/snowflake/account', WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')

    snf_user_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/user', WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')

    snf_key_param = ssm_client.get_parameter(
        Name='/users/snowflake/account/password', WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}
    if (env_value == 'qa'):
        env_var['database'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database'] = 'PROD_RZ'
    else:
        env_var['database'] = 'DEV_RZ'

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'
    # env_var['warehouse'] = 'INVH_ANALYTICS_WAREHOUSE',

    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"

    env_var['schema'] = 'account_usage'
    env_var['database'] = 'snowflake'
    return env_var


def set_connection_to_snowflake(sf_secret):
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database'],
              'schema': sf_secret['schema'],
              'snowflake_role': sf_secret['role'],
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur


def storage_report(**kwargs):
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    storage_cost_converter = Variable.get("storage_cost_converter")
    snf_command = f"""
        WITH storage_usage AS (
            SELECT
                DATABASE_NAME,
                to_char(USAGE_DATE, 'YYYY-MM') AS month,
                max(AVERAGE_DATABASE_BYTES + AVERAGE_FAILSAFE_BYTES + average_hybrid_table_storage_bytes) / (1024 * 1024 * 1024 * 1024) AS avg_disk_size,
            FROM
                SNOWFLAKE.ACCOUNT_USAGE.DATABASE_STORAGE_USAGE_HISTORY
            WHERE
                month = to_char(CURRENT_DATE, 'YYYY-MM')
            GROUP BY
                DATABASE_NAME, month
        )
        SELECT
            DATABASE_NAME,
            MONTH,
            ROUND(avg_disk_size, 3)  AS TOTAL_DISK_SIZE_TB,
            ROUND(avg_disk_size  * {storage_cost_converter}, 3) AS ESTIMATED_COST_OF_CURRENT_MONTH
        FROM
            storage_usage
        ORDER BY
            ESTIMATED_COST_OF_CURRENT_MONTH DESC
        LIMIT 20;
    """
    cursor.execute(snf_command)
    result = cursor.fetchall()
    df = pd.DataFrame(result, columns=['DATABASE_NAME', 'MONTH', 'TOTAL_DISK_SIZE_TB', 'ESTIMATED_COST_OF_CURRENT_MONTH'])
    df['TOTAL_DISK_SIZE_TB'] = df['TOTAL_DISK_SIZE_TB'].round(3).astype(str)
    df['ESTIMATED_COST_OF_CURRENT_MONTH'] = df['ESTIMATED_COST_OF_CURRENT_MONTH'].round(3).astype(str)
    return df


def previous_day_cost():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    env = sf_secret['env'].upper()
    cursor = set_connection_to_snowflake(sf_secret)
    time_zone_command = """ALTER SESSION SET TIMEZONE = 'UTC';"""
    # SQL command to fetch the snowflake cost and mtd cost for the previous 7 days
    snf_command = f"""
        WITH COSTS AS (
            SELECT
                DATE(EXECUTION_START_TIME) AS EXECUTION_DATE,
                SUM(QUERY_COST) AS DAILY_COST
            FROM quality.{env}.snf_query_cost_estimate
            WHERE DATE(EXECUTION_START_TIME) >= DATEADD('day', -32, CURRENT_DATE)
            GROUP BY DATE(EXECUTION_START_TIME)
        ),
        DAILY_COSTS AS(
            SELECT
                EXECUTION_DATE,
                DAILY_COST
            FROM COSTS
            WHERE EXECUTION_DATE >= DATEADD('day', -7, CURRENT_DATE)
            AND EXECUTION_DATE < CURRENT_DATE
        ),
        mtd_costs AS (
            SELECT
                d1.EXECUTION_DATE,
                d1.DAILY_COST,
                SUM(D2.DAILY_COST) AS MTD_COST
            FROM daily_costs d1
            JOIN COSTS d2
                ON d2.EXECUTION_DATE <= d1.EXECUTION_DATE
            WHERE MONTH(D2.EXECUTION_DATE) = MONTH(D1.EXECUTION_DATE)
            GROUP BY d1.EXECUTION_DATE, d1.DAILY_COST
        )
        SELECT
            D.EXECUTION_DATE,
            ROUND(D.DAILY_COST, 0) AS DAILY_COST,
            ROUND(M.MTD_COST, 0) AS MTD_COST
        FROM
            DAILY_COSTS D LEFT JOIN
            MTD_COSTS M ON D.EXECUTION_DATE = M.EXECUTION_DATE
        ORDER BY 1 DESC
    ;"""
    cursor.execute(time_zone_command)
    cursor.execute(snf_command)
    result = cursor.fetchall()
    df = pd.DataFrame(result, columns=['EXECUTION_DATE', 'DAILY_COST', 'MTD_COST'])
    return df


def report(env):
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    cursor = set_connection_to_snowflake(sf_secret)
    time_zone_command = """ALTER SESSION SET TIMEZONE = 'UTC';"""
    snf_command = f"""
    WITH
    filtered_queries AS (
        SELECT
            query_id,
            query_text AS original_query_text,
            REPLACE(REPLACE(query_tag, '\n', ''), ' ', '') AS query_tag,
            split_part(DATABASE_NAME, '_', 1) AS ENV,
            WAREHOUSE_NAME,
            DATEADD(
                'millisecond',
                queued_overload_time + compilation_time +
                queued_provisioning_time + queued_repair_time +
                list_external_files_time,
                start_time
            ) AS execution_start_time,
            end_time
        FROM snowflake.account_usage.query_history AS q
        WHERE TRUE
            AND warehouse_size IS NOT NULL
            AND query_tag IS NOT NULL and query_tag != ''
            AND ENV LIKE '%{env}%'
            AND start_time >= DATEADD('day', -30, DATEADD('day', -1, CURRENT_DATE))
    ),
    -- 1 row per hour from 30 days ago until the end of today
    hours_list AS (
        SELECT
            DATEADD(
                'hour',
                '-' || row_number() over (order by null),
                DATEADD('day', '+1', CURRENT_DATE)
            ) as hour_start,
            DATEADD('hour', '+1', hour_start) AS hour_end
        FROM TABLE(generator(rowcount => (24*30))) t
    ),
    -- 1 row per hour a query ran
    query_hours AS (
        SELECT
            hl.hour_start,
            hl.hour_end,
            queries.*
        FROM hours_list AS hl
        INNER JOIN filtered_queries AS queries
            ON hl.hour_start >= DATE_TRUNC('hour', queries.execution_start_time)
            AND hl.hour_start <= queries.end_time
    ),
    query_seconds_per_hour AS (
        SELECT
            *,
            DATEDIFF('millisecond', GREATEST(execution_start_time, hour_start), LEAST(end_time, hour_end)) AS num_milliseconds_query_ran,
            SUM(num_milliseconds_query_ran) OVER (PARTITION BY WAREHOUSE_NAME, hour_start) AS total_query_milliseconds_in_hour,
            num_milliseconds_query_ran/total_query_milliseconds_in_hour AS fraction_of_total_query_time_in_hour,
            hour_start AS hour
        FROM query_hours
    ),
    credits_billed_per_hour AS (
        SELECT
            start_time AS hour,
            WAREHOUSE_NAME,
            credits_used
        FROM snowflake.account_usage.warehouse_metering_history
    ),
    query_cost AS (
        SELECT
            query.*,
            CASE WHEN DATE(query.execution_start_time) <= '2025-01-16'
                THEN credits.credits_used*2.64
                WHEN DATE(query.execution_start_time) > '2025-01-16'
                THEN credits.credits_used*2.52
            END as actual_warehouse_cost,
            CASE WHEN DATE(query.execution_start_time) <= '2025-01-16'
                THEN credits.credits_used*fraction_of_total_query_time_in_hour*2.64
                WHEN DATE(query.execution_start_time) > '2025-01-16'
                THEN credits.credits_used*fraction_of_total_query_time_in_hour*2.52
            END as query_allocated_cost_in_hour
        FROM query_seconds_per_hour AS query
        INNER JOIN credits_billed_per_hour AS credits
            ON query.WAREHOUSE_NAME=credits.WAREHOUSE_NAME
            AND query.hour=credits.hour
    ),
    cost_per_query AS (
        SELECT
            to_char(execution_start_time, 'yyyy-mm-dd') as execution_start_time,
            WAREHOUSE_NAME,
            ENV,
            try_parse_json(query_tag):DAG_ID as dag_id,
            SUM(query_allocated_cost_in_hour) AS query_cost,
            ANY_VALUE(original_query_text) AS original_query_text,
            SUM(num_milliseconds_query_ran) / 1000 AS execution_time_s
        FROM query_cost
        WHERE DAG_ID is not null AND DAG_ID != 'None'
        GROUP BY 1,2,3,4
    ),
     day_model as (
        select
        execution_start_time,
        dag_id,
        warehouse_name,
        execution_time_s
        from cost_per_query
        group by dag_id, execution_start_time, warehouse_name, execution_time_s
    ),
    day_cost as (
        select
        a.execution_start_time,
        a.warehouse_name,
        a.dag_id,
        coalesce(query_cost,0) as day_cost
        from Day_model a join cost_per_query b on
        a.dag_id = b.dag_id and a.execution_start_time = b.execution_start_time and a.warehouse_name = b.warehouse_name
        WHERE a.execution_start_time = TO_CHAR(DATEADD('day', -1, CURRENT_DATE), 'yyyy-mm-dd')
    ),
    week_cost as (
        select
            a.execution_start_time,
            a.warehouse_name,
            a.dag_id,
            coalesce(query_cost,0) as week_cost
        from Day_model a join cost_per_query b on
            a.dag_id = b.dag_id and a.execution_start_time = b.execution_start_time and a.warehouse_name = b.warehouse_name
        where a.execution_start_time >= TO_CHAR(DATEADD('day', -7, CURRENT_DATE), 'yyyy-mm-dd')
    ),
    month_cost as (
        select
            a.execution_start_time,
            a.warehouse_name,
            a.dag_id,
            coalesce(query_cost,0) as month_cost
        from Day_model a join cost_per_query b on
            a.dag_id = b.dag_id and a.execution_start_time = b.execution_start_time and a.warehouse_name = b.warehouse_name
        where a.execution_start_time >= TO_CHAR(DATEADD('day', -30, CURRENT_DATE), 'yyyy-mm-dd')
    )
    SELECT
        a.DAG_ID,
        a.WAREHOUSE_NAME,
        ROUND(coalesce(sum(d.day_cost),0), 3) as LAST_DAY_COST,
        ROUND(coalesce(sum(w.week_cost),0), 3) as LAST_7_DAYS_COST,
        ROUND(coalesce(sum(m.month_cost),0), 3) as LAST_30_DAYS_COST,
        ROUND(AVG(m.month_cost), 3) AS MEAN,
        ROUND(STDDEV(a.query_cost), 3) as STANDARD_DEVIATION
    FROM cost_per_query a
        left join day_cost d on a.dag_id = d.dag_id and a.WAREHOUSE_NAME = d.WAREHOUSE_NAME and a.EXECUTION_START_TIME = d.EXECUTION_START_TIME
        left join week_cost w on a.dag_id = w.dag_id and a.WAREHOUSE_NAME = w.WAREHOUSE_NAME and a.EXECUTION_START_TIME = w.EXECUTION_START_TIME
        left join month_cost m on a.dag_id = m.dag_id and a.WAREHOUSE_NAME = m.WAREHOUSE_NAME and a.EXECUTION_START_TIME = m.EXECUTION_START_TIME
    GROUP BY 1,2
    order by LAST_7_DAYS_COST desc
    limit 20
    ;
    """
    cursor.execute(time_zone_command)
    cursor.execute(snf_command)
    result = cursor.fetchall()
    cleaned_result = [[clean_text(col) for col in row] for row in result]
    df = pd.DataFrame(cleaned_result, columns=['DAG_ID', 'WAREHOUSE_NAME', 'LAST_DAY_COST', 'LAST_7_DAYS_COST', 'LAST_30_DAYS_COST',
                                               'MEAN_COST', 'STANDARD_DEVIATION'])
    df['STANDARD_DEVIATION'] = df['STANDARD_DEVIATION'].round(3).astype(str)
    logging.info('query completed')

    return df


def user():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    env = sf_secret['env'].upper()
    cursor = set_connection_to_snowflake(sf_secret)
    time_zone_command = """ALTER SESSION SET TIMEZONE = 'UTC';"""
    snf_command = f"""
        SELECT * FROM QUALITY.{env}.SNF_USER_COST_ESTIMATE order by LAST_7DAYS_COST desc limit 20;
    """
    cursor.execute(time_zone_command)
    cursor.execute(snf_command)
    result = cursor.fetchall()
    df = pd.DataFrame(result, columns=['USER_NAME', 'TEAM', 'LAST_DAY_COST', 'LAST_7_DAYS_COST', 'LAST_30_DAYS_COST'])
    return df


def team():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    env = sf_secret['env'].upper()
    cursor = set_connection_to_snowflake(sf_secret)
    time_zone_command = """ALTER SESSION SET TIMEZONE = 'UTC';"""
    snf_command = f"""
        SELECT * FROM QUALITY.{env}.SNF_TEAM_COST_ESTIMATE order by LAST_7DAYS_COST desc limit 20;
    """
    cursor.execute(time_zone_command)
    cursor.execute(snf_command)
    result = cursor.fetchall()
    df = pd.DataFrame(result, columns=['TEAM_NAME', 'LAST_DAY_COST', 'LAST_7_DAYS_COST', 'LAST_30_DAYS_COST'])
    return df


def svc():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_snowflake_info(client)
    env = sf_secret['env'].upper()
    cursor = set_connection_to_snowflake(sf_secret)
    time_zone_command = """ALTER SESSION SET TIMEZONE = 'UTC';"""
    snf_command = f"""
        SELECT * FROM QUALITY.{env}.SNF_SERVICE_ACCOUNT_COST_ESTIMATE ORDER BY LAST_7DAYS_COST DESC LIMIT 20;
    """
    cursor.execute(time_zone_command)
    cursor.execute(snf_command)
    result = cursor.fetchall()
    df = pd.DataFrame(result, columns=['SERVICE_ACCOUNT', 'LAST_DAY_COST', 'LAST_7_DAYS_COST', 'LAST_30_DAYS_COST'])
    return df


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def select_col(x):
    # Define cell styles
    highlight_style = 'background-color: #F5B7B1'

    # Copy the DataFrame to avoid modifying the original
    dummy_dataframe = x.copy(deep=True)

    # Convert relevant columns to Decimal
    mean_cost_decimal = dummy_dataframe['MEAN_COST'].apply(Decimal)
    last_day_cost_decimal = dummy_dataframe['LAST_DAY_COST'].apply(Decimal)
    decimal_value = Decimal('1.2')

    # Create a mask for conditional formatting
    mask1 = (last_day_cost_decimal > (decimal_value * mean_cost_decimal))

    # Create a default style DataFrame
    df_style = pd.DataFrame('', index=x.index, columns=x.columns)

    # Apply the highlight style to 'LAST_DAY_COST' where the condition is met
    df_style.loc[mask1, 'LAST_DAY_COST'] = highlight_style

    # Return the styling using apply and set_table_styles
    return df_style


def highlight_col(x):
    # Define cell styles
    highlight_style = 'background-color: #F5B7B1'
    # Copy the DataFrame to avoid modifying the original
    dummy_dataframe = x.copy(deep=True)
    daily_cost = dummy_dataframe['DAILY_COST'].apply(Decimal)
    mask1 = (daily_cost > 600)
    df_style = pd.DataFrame('', index=x.index, columns=x.columns)
    # Apply the highlight style to 'DAILY_COST' where the condition is met
    df_style.loc[mask1, 'DAILY_COST'] = highlight_style
    return df_style


def email_alert():
    user_cost = user()
    team_cost = team()
    svc_cost = svc()
    previous_cost = previous_day_cost()
    user_cost = user_cost.style.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    user_cost = user_cost.set_table_styles([{'selector': 'th', 'props': [
        ('font-size', '12pt'), ('border-style', 'solid'),
        ('border-width', '1.2px')]}])
    team_cost = team_cost.style.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    team_cost = team_cost.set_table_styles([{'selector': 'th', 'props': [
        ('font-size', '12pt'), ('border-style', 'solid'),
        ('border-width', '1.2px')]}])
    svc_cost = svc_cost.style.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    svc_cost = svc_cost.set_table_styles([{'selector': 'th', 'props': [
        ('font-size', '12pt'), ('border-style', 'solid'),
        ('border-width', '1.2px')]}])
    snowflake_cost_dev = report('DEV')
    snowflake_cost_qa = report('QA')
    snowflake_cost_prod = report('PROD')

    # Apply the conditional formatting to snowflake_cost_dev
    snowflake_cost_dev_styled = snowflake_cost_dev.style.apply(select_col, axis=None)
    snowflake_cost_dev_styled = snowflake_cost_dev_styled.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'}
    ).set_table_styles([{
        'selector': 'th',
        'props': [('font-size', '12pt'), ('border-style', 'solid'), ('border-width', '1.2px')]
    }])
    # Apply the conditional formatting to snowflake cost table
    previous_cost_styled = previous_cost.style.apply(highlight_col, axis=None)
    previous_cost_styled = previous_cost_styled.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'}
    ).set_table_styles([{
        'selector': 'th',
        'props': [('font-size', '12pt'), ('border-style', 'solid'), ('border-width', '1.2px')]
    }])
    # Apply the conditional formatting to snowflake_cost_qa
    snowflake_cost_qa_styled = snowflake_cost_qa.style.apply(select_col, axis=None)
    snowflake_cost_qa_styled = snowflake_cost_qa_styled.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'}
    ).set_table_styles([{
        'selector': 'th',
        'props': [('font-size', '12pt'), ('border-style', 'solid'), ('border-width', '1.2px')]
    }])
    # Apply the conditional formatting to snowflake_cost_prod
    snowflake_cost_prod_styled = snowflake_cost_prod.style.apply(select_col, axis=None)
    snowflake_cost_prod_styled = snowflake_cost_prod_styled.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'}
    ).set_table_styles([{
        'selector': 'th',
        'props': [('font-size', '12pt'), ('border-style', 'solid'), ('border-width', '1.2px')]
    }])
    storage_cost = storage_report()
    storage_cost = storage_cost.style.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    storage_cost = storage_cost.set_table_styles([{'selector': 'th', 'props': [
        ('font-size', '12pt'), ('border-style', 'solid'),
        ('border-width', '1.2px')]}])
    Alert_To = []
    auxiliaryList = Variable.get(
        "snowflake_report_recipients", deserialize_json=True)
    for key in auxiliaryList.keys():
        Alert_To.append(auxiliaryList[key])
    try:
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        msg1 = MIMEMultipart()
        obj = get_smtp_obj()
        smtp_body = """\
        <html>
        <head></head>
        <body>
        <h3>Daily and Month-to-Date Snowflake Cost </h3>{0}
        <p><strong>NOTE:</strong> There could be difference of 10 USD in the reported snowflake daily cost.</p>
        <br>
        <br>
        <h3>Top Cost-Consuming DAGs in DEV Environment</h3>{1}
        <p><strong>NOTE:</strong> "scheduled_jobs" refer to the dbt models that run on a schedule basis and are not triggered by Airflow.</p>
        <br>
        <br>
        <h3>Top Cost-Consuming DAGs in QA Environment</h3>{2}
        <p><strong>NOTE:</strong> "scheduled_jobs" refer to the dbt models that run on a schedule basis and are not triggered by Airflow.</p>
        <br>
        <br>
        <h3>Top Cost-Consuming DAGs in PROD Environment</h3>{3}
        <p><strong>NOTE:</strong> "scheduled_jobs" refer to the dbt models that run on a schedule basis and are not triggered by Airflow.</p>
        <br>
        <br>
        <h3>Top Cost-Consuming Individual Users</h3>{4}
        <br>
        <br>
        <h3>Cost Allocation by Teams</h3>{5}
        <br>
        <br>
        <h3>Top Cost-Consuming Service Accounts</h3>{6}
        <br>
        <br>
        <h3>Top Storage-consuming Databases</h3>{7}
        <br>
        <br>
        </body>
        </html>
        """.format(previous_cost_styled.to_html(), snowflake_cost_dev_styled.to_html(), snowflake_cost_qa_styled.to_html(), snowflake_cost_prod_styled.to_html(),
                   user_cost.to_html(), team_cost.to_html(), svc_cost.to_html(), storage_cost.to_html()
                   )
        email_subject = "Snowflake Cost Report"
        msg1['Subject'] = email_subject
        msg1['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg1.attach(mime_body)
        obj.sendmail(to_addrs=Alert_To, from_addr=smtp_from, msg=msg1.as_string())
        obj.quit()
    except Exception as err:
        logging.info(err)


mail_task = PythonOperator(
    task_id='mail_task',
    python_callable=email_alert, dag=dag,
    provide_context=True
)


start = DummyOperator(task_id="start_dag", dag=dag)
end = DummyOperator(task_id="end_dag", dag=dag)

start >> mail_task >> end
