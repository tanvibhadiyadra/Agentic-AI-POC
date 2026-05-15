from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import date, timedelta
from custom.common.email_alert import email_alert
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
import pendulum
import logging
from airflow.models import Variable
import smtplib
import re
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pandas import DataFrame
from airflow.configuration import conf


default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2026, 1, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}


dag = DAG(
    'snowflake_datafreshness_monitoring_pipeline',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 8 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=60)
)


WEEKDAY_LOOKUP = {
    'monday': 0,
    'mon': 0,
    'tuesday': 1,
    'tue': 1,
    'tues': 1,
    'wednesday': 2,
    'wed': 2,
    'thursday': 3,
    'thu': 3,
    'thurs': 3,
    'friday': 4,
    'fri': 4,
    'saturday': 5,
    'sat': 5,
    'sunday': 6,
    'sun': 6,
}

SCHEDULE_TAG_NAME = 'SCHEDULE_TAG'
SCHEDULE_HISTORY_LOOKBACK_DAYS = 160
SCHEDULED_DEVIATION_HISTORY_COUNT = 5
DEFAULT_DEVIATION_HISTORY_COUNT = 5


def _is_missing(value):
    return value is None or value != value or str(value).strip() == ''


def _is_excluded_for_check(exclusion_tag, check_token):
    if _is_missing(exclusion_tag):
        return False
    return check_token.upper() in str(exclusion_tag).upper()


def _get_schedule_components(schedule_tag_value):
    if _is_missing(schedule_tag_value):
        return set(), set()

    value = str(schedule_tag_value).strip().lower()
    weekdays = set()
    for token, weekday_num in WEEKDAY_LOOKUP.items():
        if re.search(rf"\b{re.escape(token)}\b", value):
            weekdays.add(weekday_num)

    day_numbers = set(
        int(day_num)
        for day_num in re.findall(r'\b([12]?\d|3[01])(?:st|nd|rd|th)?(?:\s+of\s+every\s+month)?\b', value)
        if 1 <= int(day_num) <= 31
    )

    return weekdays, day_numbers


def _get_schedule_match_status(schedule_tag_value, run_date):
    if _is_missing(schedule_tag_value):
        return None

    weekdays, day_numbers = _get_schedule_components(schedule_tag_value)

    if not weekdays and not day_numbers:
        return None

    return run_date.weekday() in weekdays or run_date.day in day_numbers


def _get_prior_matching_dates(schedule_tag_value, run_date, limit, max_lookback_days=SCHEDULE_HISTORY_LOOKBACK_DAYS):
    weekdays, day_numbers = _get_schedule_components(schedule_tag_value)
    if not weekdays and not day_numbers:
        return []

    matching_dates = []
    candidate_date = run_date - timedelta(days=1)
    days_scanned = 0

    while days_scanned < max_lookback_days and len(matching_dates) < limit:
        if candidate_date.weekday() in weekdays or candidate_date.day in day_numbers:
            matching_dates.append(candidate_date)
        candidate_date -= timedelta(days=1)
        days_scanned += 1

    return matching_dates


def _get_row_history_lookup(df):
    history_lookup = {}
    for row in df.itertuples(index=False):
        history_lookup[(row.DATABASE_NAME, row.SCHEMA_NAME, row.TABLE_NAME, row.RUN_DATE)] = row.ROW_COUNT
    return history_lookup


def _build_diff_count_frame(current_df, history_lookup, run_date):
    columns = [
        'CURRENT_DATE',
        'DATABASE_NAME',
        'SCHEMA_NAME',
        'TABLE_NAME',
        "TODAY'S_COUNT",
        "YESTERDAY'S_COUNT",
        'OWNER',
        'EXCLUSION_CHECK',
        'FRESHNESS_SCHEDULE',
    ]
    diff_rows = []

    for row in current_df.itertuples(index=False):
        if row.ROW_COUNT == 0:
            continue

        schedule_tag = row.FRESHNESS_SCHEDULE
        schedule_match_status = _get_schedule_match_status(schedule_tag, run_date)

        if schedule_match_status is not None:
            prior_dates = _get_prior_matching_dates(schedule_tag, run_date, 1)
        else:
            prior_dates = [run_date - timedelta(days=1)]

        if not prior_dates:
            continue

        previous_run_date = prior_dates[0]
        previous_row_count = history_lookup.get(
            (row.DATABASE_NAME, row.SCHEMA_NAME, row.TABLE_NAME, previous_run_date)
        )

        if previous_row_count is None or row.ROW_COUNT != previous_row_count:
            continue

        diff_rows.append({
            'CURRENT_DATE': run_date,
            'DATABASE_NAME': row.DATABASE_NAME,
            'SCHEMA_NAME': row.SCHEMA_NAME,
            'TABLE_NAME': row.TABLE_NAME,
            "TODAY'S_COUNT": row.ROW_COUNT,
            "YESTERDAY'S_COUNT": previous_row_count,
            'OWNER': row.OWNER,
            'EXCLUSION_CHECK': row.EXCLUSION_CHECK,
            'FRESHNESS_SCHEDULE': row.FRESHNESS_SCHEDULE,
        })

    return DataFrame(diff_rows, columns=columns)


def _build_deviation_count_frame(current_df, history_lookup, run_date):
    columns = [
        'DATABASE_NAME',
        'SCHEMA_NAME',
        'TABLE_NAME',
        'ROW_COUNT',
        'LAST_5_DAYS_AVG',
        'LOWER_LIMIT',
        'UPPER_LIMIT',
        'OWNER',
        'EXCLUSION_CHECK',
        'FRESHNESS_SCHEDULE',
    ]
    deviation_rows = []

    for row in current_df.itertuples(index=False):
        schedule_tag = row.FRESHNESS_SCHEDULE
        schedule_match_status = _get_schedule_match_status(schedule_tag, run_date)

        if schedule_match_status is not None:
            prior_dates = _get_prior_matching_dates(schedule_tag, run_date, SCHEDULED_DEVIATION_HISTORY_COUNT)
        else:
            prior_dates = [
                run_date - timedelta(days=offset)
                for offset in range(1, DEFAULT_DEVIATION_HISTORY_COUNT + 1)
            ]

        historical_counts = [
            history_lookup[(row.DATABASE_NAME, row.SCHEMA_NAME, row.TABLE_NAME, prior_date)]
            for prior_date in prior_dates
            if (row.DATABASE_NAME, row.SCHEMA_NAME, row.TABLE_NAME, prior_date) in history_lookup
        ]

        if not historical_counts:
            continue

        historical_avg = sum(historical_counts) / len(historical_counts)
        lower_limit = round(historical_avg * 0.80, 2)
        upper_limit = round(historical_avg * 1.20, 2)

        if lower_limit <= row.ROW_COUNT <= upper_limit:
            continue

        deviation_rows.append({
            'DATABASE_NAME': row.DATABASE_NAME,
            'SCHEMA_NAME': row.SCHEMA_NAME,
            'TABLE_NAME': row.TABLE_NAME,
            'ROW_COUNT': row.ROW_COUNT,
            'LAST_5_DAYS_AVG': round(historical_avg, 2),
            'LOWER_LIMIT': lower_limit,
            'UPPER_LIMIT': upper_limit,
            'OWNER': row.OWNER,
            'EXCLUSION_CHECK': row.EXCLUSION_CHECK,
            'FRESHNESS_SCHEDULE': row.FRESHNESS_SCHEDULE,
        })

    return DataFrame(deviation_rows, columns=columns)


def _filter_rows_for_check(df, exclusion_token, run_date):
    if df.empty:
        return df

    def should_include_row(row):
        exclusion_tag = row.get('EXCLUSION_CHECK')
        schedule_tag = row.get('FRESHNESS_SCHEDULE')
        schedule_match_status = _get_schedule_match_status(schedule_tag, run_date)

        # If schedule tag exists (valid or invalid):
        if schedule_match_status is not None:
            # Schedule tag matches → respect EXCLUDED_FROM
            if schedule_match_status is True:
                # If EXCLUDED_FROM exists, run checks not listed there; otherwise run all checks
                return not _is_excluded_for_check(exclusion_tag, exclusion_token)
            # Schedule tag doesn't match → run only ZERO-COUNT check
            elif schedule_match_status is False:
                return exclusion_token == 'ZERO-COUNT'

        # No schedule tag (or invalid schedule tag that returns None):
        # → use EXCLUDED_FROM: skip only checks listed there, run the rest.
        # If EXCLUDED_FROM is also missing, run checks by default.
        return not _is_excluded_for_check(exclusion_tag, exclusion_token)

    filtered = df[df.apply(should_include_row, axis=1)].reset_index(drop=True)
    return filtered.drop(columns=['EXCLUSION_CHECK', 'FRESHNESS_SCHEDULE'], errors='ignore')


def get_ssm_value(name):
    client = aws_utility.create_client('ssm')
    value = aws_utility.get_param_value(client, name)
    return value


def get_snowflake_info():
    env_value = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    logging.info('Getting snowflake credentials')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    env_var = {
        'env': env_value,
        'snf_account': ssm_params.get('/users/snowflake/account'),
        'snf_user': ssm_params.get('/users/snowflake/account/user')
    }
    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'
    env_var['database'] = 'QUALITY'
    env_var['schema'] = env_value.upper()
    env_var['role'] = f"SVC_{env_value.upper()}_ETL_ROLE"
    params = {'snowflake_user': env_var['snf_user'],
              'account': env_var['snf_account'],
              'warehouse': env_var['warehouse'],
              'database': env_var['database'],
              'schema': env_var['schema'],
              'snowflake_role': env_var['role']
              }
    snowflake_cur = SnowflakeCursor(params)
    return snowflake_cur, env_var['env']


def insert_rowcount():
    cursor, env = get_snowflake_info()
    databases = [f"{env.upper()}_RZ", f"{env.upper()}_RCZ", f"{env.upper()}_TZ", f"{env.upper()}_CZ"]
    cursor.execute(f""" DELETE FROM QUALITY.{env.upper()}.DATA_REFRESH_AUDIT WHERE RUN_DATE = CURRENT_DATE;""")
    for db in databases:
        query = f"""
            INSERT INTO QUALITY.{env.upper()}.DATA_REFRESH_AUDIT
            (RUN_DATE, DATABASE_NAME, SCHEMA_NAME, TABLE_NAME, ROW_COUNT,RECORDS_INSERTED,
            RECORDS_UPDATED,DML_COUNTS)
            SELECT
                CURRENT_DATE,
                TABLE_CATALOG,
                TABLE_SCHEMA,
                TABLE_NAME,
                ROW_COUNT,
                0 AS RECORDS_INSERTED,
                0 AS RECORDS_UPDATED,
                0 AS DML_COUNTS
            FROM {db}.INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','PUBLIC')
                AND TABLE_TYPE = 'BASE TABLE' AND TABLE_NAME NOT IN ('DATABASECHANGELOG','DATABASECHANGELOGLOCK');
        """
        cursor.execute(query)
        logging.info(f'Row counts of all the tables in {db} are inserted in to DATA_REFRESH_AUDIT table')
    cursor.close()
    dml_history()


def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def send_email(df1, df2, df3, env, key, value):
    try:
        obj = get_smtp_obj()
        today = date.today()
        env = env.upper()
        sections = []
        if not df1.empty:
            sections.append(f"""
            <h3>Tables with Zero Row Count Today</h3>
            {df1.to_html(index=True, justify="center", border=1)}<br><br>
            """)
        if not df2.empty:
            sections.append(f"""
            <h3>Tables with Unchanged Row Count Compared to Yesterday</h3>
            {df2.to_html(index=True, justify="center", border=1)}<br><br>
            """)
        if not df3.empty:
            sections.append(f"""
            <h3>Tables with Row Count Deviating by More Than ±20% from the Last-5-Day Average</h3>
            {df3.to_html(index=True, justify="center", border=1)}
            """)
        if not sections:
            print(f"No alerts to send for {key} owner tables. Skipping email.")
            return
        smtp_body = f"""
            <html>
            <head></head>
            <body>
                {''.join(sections)}
            </body>
            </html>
        """
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        msg = MIMEMultipart('alternative')
        msg['Subject'] = f"Alert: {key} | Snowflake {env} Data Freshness Report - {today}"
        # alert_recipients = get_ssm_value('/apps/airflow/alert_recipient')
        if key == 'UNASSIGNED':
            alert_recipients = ['EDA-Product@invitationhomes.com']
            msg['Subject'] = f"Alert: Snowflake {env} Tables with Unassigned Owner - Data Freshness Report - {today}"
        else:
            alert_recipients = ['ED-Core@invitationhomes.com', 'event-50h41086@dtdg.co']
        if key != 'ED-CORE':
            alert_recipients.append(value)
        msg["To"] = ", ".join(alert_recipients)
        msg['From'] = smtp_from
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)
        # Send email
        obj.sendmail(to_addrs=alert_recipients, from_addr=smtp_from, msg=msg.as_string())
        obj.quit()
    except Exception:
        logging.exception("Failed to send freshness report email")
        raise


def data_refresh():
    cursor, env = get_snowflake_info()
    run_date = date.today()

    sql_current = f"""
        WITH TABLE_TAGS AS (
            SELECT OBJECT_DATABASE AS DATABASE_NAME,
                OBJECT_SCHEMA   AS SCHEMA_NAME,
                OBJECT_NAME     AS TABLE_NAME,
                MAX(CASE WHEN TAG_NAME = 'OWNER' THEN TAG_VALUE END) AS OWNER,
                MAX(CASE WHEN TAG_NAME = 'EXCLUDED_FROM' THEN TAG_VALUE END) AS EXCLUSION_CHECK,
                MAX(CASE WHEN TAG_NAME = '{SCHEDULE_TAG_NAME}' THEN TAG_VALUE END) AS FRESHNESS_SCHEDULE
            FROM SNOWFLAKE.ACCOUNT_USAGE.TAG_REFERENCES
            WHERE DOMAIN = 'TABLE'
            AND OBJECT_DELETED IS NULL
            GROUP BY 1,2,3)
            SELECT T1.DATABASE_NAME,
                T1.SCHEMA_NAME,
                T1.TABLE_NAME,
                T1.ROW_COUNT,
                COALESCE(T2.OWNER,'UNASSIGNED') AS OWNER,
                T2.EXCLUSION_CHECK,
                T2.FRESHNESS_SCHEDULE
            FROM QUALITY.{env}.DATA_REFRESH_AUDIT T1
            LEFT JOIN TABLE_TAGS T2
            ON T1.DATABASE_NAME = T2.DATABASE_NAME AND T1.SCHEMA_NAME = T2.SCHEMA_NAME AND T1.TABLE_NAME = T2.TABLE_NAME
            WHERE T1.RUN_DATE = CURRENT_DATE
            ORDER BY 1,2,3;
    """

    sql_history = f"""
        WITH TABLE_TAGS AS (
            SELECT OBJECT_DATABASE AS DATABASE_NAME,
                OBJECT_SCHEMA   AS SCHEMA_NAME,
                OBJECT_NAME     AS TABLE_NAME,
                MAX(CASE WHEN TAG_NAME = '{SCHEDULE_TAG_NAME}' THEN TAG_VALUE END) AS FRESHNESS_SCHEDULE
            FROM SNOWFLAKE.ACCOUNT_USAGE.TAG_REFERENCES
            WHERE DOMAIN = 'TABLE'
            AND OBJECT_DELETED IS NULL
            GROUP BY 1,2,3)
        SELECT T1.RUN_DATE,
            T1.DATABASE_NAME,
            T1.SCHEMA_NAME,
            T1.TABLE_NAME,
            T1.ROW_COUNT
        FROM QUALITY.{env}.DATA_REFRESH_AUDIT T1
        LEFT JOIN TABLE_TAGS T2
        ON T1.DATABASE_NAME = T2.DATABASE_NAME
            AND T1.SCHEMA_NAME = T2.SCHEMA_NAME
            AND T1.TABLE_NAME = T2.TABLE_NAME
        WHERE (
                T2.FRESHNESS_SCHEDULE IS NOT NULL
                AND T1.RUN_DATE BETWEEN CURRENT_DATE - {SCHEDULE_HISTORY_LOOKBACK_DAYS} AND CURRENT_DATE - 1
            )
            OR (
                T2.FRESHNESS_SCHEDULE IS NULL
                AND T1.RUN_DATE BETWEEN CURRENT_DATE - {DEFAULT_DEVIATION_HISTORY_COUNT} AND CURRENT_DATE - 1
            )
        ORDER BY T1.RUN_DATE DESC, T1.DATABASE_NAME, T1.SCHEMA_NAME, T1.TABLE_NAME;
    """

    cursor.execute(sql_current)
    current_rows = cursor.fetchall()
    current_df = DataFrame(current_rows, columns=[col[0] for col in cursor.description()])

    cursor.execute(sql_history)
    history_rows = cursor.fetchall()
    history_df = DataFrame(history_rows, columns=[col[0] for col in cursor.description()])
    cursor.close()

    history_lookup = _get_row_history_lookup(history_df)

    df1 = current_df[current_df['ROW_COUNT'] == 0].reset_index(drop=True)
    df2 = _build_diff_count_frame(current_df, history_lookup, run_date)
    df3 = _build_deviation_count_frame(current_df, history_lookup, run_date)

    df1 = _filter_rows_for_check(df1, 'ZERO-COUNT', run_date)
    df2 = _filter_rows_for_check(df2, 'DIFF-COUNT', run_date)
    df3 = _filter_rows_for_check(df3, 'DEVIATION-COUNT', run_date)

    pod = {'ED-CORE': 'ED-Core@invitationhomes.com', 'ED-CORP': 'EDA-EDW@invitationhomes.com', 'ED-IMG': 'ED-IMG@invitationhomes.com', 'ED-OPS': 'ED-OPS@invitationhomes.com', 'UNASSIGNED': 'EDA-Engineering@invitationhomes.com'}
    for key, value in pod.items():

        df1_fil = df1[df1['OWNER'] == key]
        df2_fil = df2[df2['OWNER'] == key]
        df3_fil = df3[df3['OWNER'] == key]

        df1_fil = df1_fil.reset_index(drop=True)
        df2_fil = df2_fil.reset_index(drop=True)
        df3_fil = df3_fil.reset_index(drop=True)
        send_email(df1_fil, df2_fil, df3_fil, env, key, value)


def dml_history():
    cursor, env = get_snowflake_info()
    sql = f"""
        MERGE INTO QUALITY.{env}.DATA_REFRESH_AUDIT tgt
        USING (
            SELECT
                DATABASE_NAME,
                SCHEMA_NAME,
                TABLE_NAME,
                SUM(ROWS_ADDED) AS RECORDS_INSERTED,
                SUM(ROWS_UPDATED)  AS RECORDS_UPDATED,
                COUNT(1) AS DML_COUNTS
            FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_DML_HISTORY
            WHERE START_TIME::DATE = CURRENT_DATE - 1
                AND DATABASE_NAME IN ('{env.upper()}_CZ','{env.upper()}_RCZ','{env.upper()}_RZ','{env.upper()}_TZ')
            GROUP BY 1,2,3
        ) src
        ON  tgt.RUN_DATE = CURRENT_DATE - 1
        AND tgt.DATABASE_NAME = src.DATABASE_NAME
        AND tgt.SCHEMA_NAME   = src.SCHEMA_NAME
        AND tgt.TABLE_NAME    = src.TABLE_NAME
        WHEN MATCHED THEN
        UPDATE SET
            tgt.RECORDS_INSERTED = src.RECORDS_INSERTED,
            tgt.RECORDS_UPDATED  = src.RECORDS_UPDATED,
            tgt.DML_COUNTS = src.DML_COUNTS;
    """
    logging.info(f' the dml dql for {env} tables is: {sql}')
    cursor.execute(sql)
    cursor.close()


insert_rowcount_task = PythonOperator(
    task_id='insert_today_rowcount_task',
    python_callable=insert_rowcount,
    dag=dag,
    on_failure_callback=email_alert)


data_refresh_check = PythonOperator(
    task_id='data_refresh_check_task',
    python_callable=data_refresh,
    dag=dag,
    on_failure_callback=email_alert)


insert_rowcount_task >> data_refresh_check
