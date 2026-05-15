import logging
import smtplib
from datetime import datetime, date, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import boto3
import pandas as pd
from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy import DummyOperator
from custom.common.snowflake_audit import snowflake_audit
from custom.common.email_alert import email_alert
from snowflake.sqlalchemy import URL
from sqlalchemy import create_engine
import datacompy
import warnings
import pendulum
warnings.filterwarnings('ignore')

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 12, 18, tz="America/Chicago"),
    'provide_context': True,
    'retries': 2,
    'max_active_runs': 1,
}

dag = DAG(
    'datalake-yardi-comparison-daily',
    default_args=default_args,
    catchup=False,
    schedule_interval='10 14 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=20)
)


# get boto3 client for required service.
def _get_boto_client(service_name):
    client = boto3.client(service_name, region_name='us-east-1')
    return client


# get decrypt value of mentioned parameter store
def _get_ssm_value(name):
    client = _get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource.get('Parameter').get('Value')
    return value


# get smtplib object using airflow config details
def _get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def get_snowflake_info(ssm_client):

    logging.info('Getting env info')
    env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
    env_value = env_param.get('Parameter').get('Value')
    snf_acc_param = ssm_client.get_parameter(Name='/users/snowflake/account',
                                             WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')
    snf_user_param = ssm_client.get_parameter(Name='/users/snowflake/account/user',
                                              WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')
    snf_key_param = ssm_client.get_parameter(Name='/users/snowflake/account/password',
                                             WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}
    env_var['warehouse'] = 'AWS_WH'
    return env_var


session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')
sf_secret = get_snowflake_info(client)
params = {'snowflake_user': sf_secret['snf_user'],
          'password': sf_secret['snf_key'],
          'account': sf_secret['snf_account'],
          'warehouse': sf_secret['warehouse'],
          'snowflake_role': 'sysadmin'}
env = sf_secret['env']
session = boto3.session.Session()
client = session.client('ssm', region_name='us-east-1')

yardi_db = _get_ssm_value('/yardi/db')
yardi_user = _get_ssm_value('/yardi/user')
yardi_pwd = _get_ssm_value('/yardi/pwd')
yardi_server = _get_ssm_value('/yardi/server')

snf_audit = snowflake_audit()


def get_snowflake_yardi_tables():

    try:

        query_snowflake_yardi_tables = """
        select table_name
        from prod_rz.information_schema.tables
        where table_schema='YARDI_DBO'
        and table_name not in ('DATABASECHANGELOGLOCK', 'DATABASECHANGELOG');
        """

        query_snowflake_yardi_pk = """show primary keys in schema prod_rz.yardi_dbo;"""

        engine = create_engine(URL(
            user=sf_secret['snf_user'],
            password=sf_secret['snf_key'],
            account=sf_secret['snf_account'],
            warehouse=sf_secret['warehouse'],
            role='sysadmin'))

        connection = engine.connect()

        print('connected to snowflake...')

        df_yardi_tables = pd.read_sql(query_snowflake_yardi_tables, connection)
        df_yardi_tables.columns = [x.lower() for x in df_yardi_tables.columns]

        df_yardi_tables_pk = pd.read_sql(query_snowflake_yardi_pk, connection)
        df_yardi_tables_pk.columns = [x.lower() for x in df_yardi_tables_pk.columns]
        df_yardi_tables_pk_grouped = df_yardi_tables_pk.groupby('table_name').apply(lambda x: x['column_name'].unique()).reset_index()
        df_yardi_tables_pk_grouped = pd.DataFrame(df_yardi_tables_pk_grouped)
        df_yardi_tables_pk_grouped = df_yardi_tables_pk_grouped.rename(columns={'table_name': 'table_name', 0: 'spk_column'})
        df_yardi_tables_pk_grouped = df_yardi_tables_pk_grouped[['table_name', 'spk_column']]

        df_yardi_tables = df_yardi_tables.merge(df_yardi_tables_pk_grouped, how='inner', on='table_name')

        connection.close()
        engine.dispose()

        return df_yardi_tables

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def get_yardi_cdc_cols():

    try:

        data = {'table_name': ['CAMCHARG', 'CAMRULE', 'LEASE_HISTORY', 'PERSON', 'PROSPECT', 'TENANT_HISTORY', 'TENANTAGING', 'TRANS', 'GLDETAIL', 'DETAIL'],
                'cdc_column': ['DTMMYY', ['DTCREATED', 'DTLASTMODIFIED'], 'DTOCCURRED', ['DTCREATED', 'DTLASTMODIFIED'], ['DTCREATED', 'DTLASTMODIFIED'],
                               ['DTCREATED', 'DTLASTMODIFIED', 'DTOCCURRED', 'DTEVENTLOGGED'], ['DTPERIOD', 'DTTIMESTAMP'], ['SDATECREATED', 'SDATEMODIFIED'],
                               'DTPOST', 'CASHPOST']
                }
        df_yardi_cdc = pd.DataFrame.from_dict(data)

        return df_yardi_cdc

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def merge_snowflake_yardi(df_yardi_tables, df_yardi_cdc):

    try:

        df_yardi = df_yardi_tables.merge(df_yardi_cdc, how='left', on='table_name')

        return df_yardi

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def get_source_yardi(df_yardi):

    yardi_tables = tuple([x.upper() for x in list(df_yardi['table_name'])])
    print(yardi_tables)

    try:
        # create yardi connection
        # engine = create_engine('mssql+pyodbc://{}:{}@{}/{}?driver=SQL+Server+Native+Client+11.0'.format(yardi_user, yardi_pwd, yardi_server, yardi_db))
        engine = create_engine('mssql+pymssql://{}:{}@{}/{}?'.format(yardi_user, yardi_pwd, yardi_server, yardi_db))

        print('connected to yardi...')

        yardi_query = """
        SELECT upper(table_name) AS table_name
        FROM {yardi_db}.information_schema.tables [NO LOCK]
        WHERE upper(table_name) IN {yardi_tables}
        """.format(yardi_db=yardi_db, yardi_tables=yardi_tables)

        df_yardi_source = pd.read_sql(yardi_query, con=engine)
        df_yardi_source.columns = [x.lower() for x in df_yardi_source.columns]

        engine.dispose()

        return df_yardi_source

    except Exception as e:
        print(e)
        logging.error(str(datetime.now()) + ': ' + str(e))


def merge_source_yardi(df_yardi, df_yardi_source):

    try:

        df_yardi = df_yardi.merge(df_yardi_source, how='inner', on='table_name')

        return df_yardi

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def compare_tables(df_yardi):

    list_mismatch = []
    for i, row in df_yardi.iterrows():

        table_name = row['table_name']
        spk_column = row['spk_column']

        if table_name in ('PROSPECT', 'PROPERTY', 'TRANS', 'DETAIL', 'TENANT'):
            row_count = 5000

        else:
            row_count = 50000

        spk_order_query = '{spk_column}'.format(spk_column=spk_column[0])

        if len(spk_column) > 1:

            for s in spk_column[1:]:
                spk_order_query = spk_order_query + ', {spk_name}'.format(spk_name=s)

        else:
            pass

        print(table_name)
        print(spk_column)

        try:

            engine = create_engine(URL(
                user=sf_secret['snf_user'],
                password=sf_secret['snf_key'],
                account=sf_secret['snf_account'],
                warehouse=sf_secret['warehouse'],
                role='sysadmin',
            ))
            connection = engine.connect().execution_options(stream_results=True)

            snowflake_query = """
            select *
            from prod_rz.yardi_dbo.{table_name} dbo
            order by {spk_order_query} desc
            limit {row_count}
            ;""".format(row_count=row_count, table_name=table_name, spk_order_query=spk_order_query)

            print('beginning snowflake query...')
            df_snowflake_chunk = pd.read_sql(snowflake_query, con=connection, chunksize=2000)
            print('query complete...')
            df_snowflake = []
            for gen in df_snowflake_chunk:
                df_snowflake.append(gen)
            df_snowflake = pd.concat(df_snowflake)

            connection.close()
            engine.dispose()

        except Exception as e:
            print(e)
            logging.exception(e, exc_info=True)

        try:

            engine = create_engine('mssql+pymssql://{}:{}@{}/{}?'.format(yardi_user, yardi_pwd, yardi_server, yardi_db))

            yardi_query = """
            SELECT top {row_count} *
            FROM {yardi_db}.dbo.{table_name} [NO LOCK]
            order by {spk_order_query} desc
            """.format(row_count=row_count, yardi_db=yardi_db, table_name=table_name, spk_order_query=spk_order_query)

            print('beginning sql server query...')
            df_yardi_chunk = pd.read_sql(yardi_query, con=engine, chunksize=2000)
            print('query complete...')
            df_yardi = []
            for gen in df_yardi_chunk:
                df_yardi.append(gen)
            df_yardi = pd.concat(df_yardi)

            engine.dispose()

        except Exception as e:
            print(e)
            logging.exception(e, exc_info=True)

        try:

            compare = datacompy.Compare(df_snowflake, df_yardi,
                                        join_columns=spk_column,
                                        df1_name='snowflake',
                                        df2_name='source',
                                        ignore_spaces=True
                                        )

            df_mismatch = compare.all_mismatch(ignore_matching_cols=True)
            df_mismatch = df_mismatch.iloc[:100]
            print('datacompy comparison done...')
            print('df_mismatch.shape :', df_mismatch.shape)

        except Exception as e:
            print(e)
            logging.exception(e, exc_info=True)

        try:

            if df_mismatch.shape[0] != 0:

                print('df_mismatch :', df_mismatch.head())
                mismatch_cols = list(df_mismatch.columns)
                mismatch_cols = [x.replace('_df1', '').replace('_df2', '') for x in mismatch_cols]
                mismatch_cols = list(set(mismatch_cols))
                spk_column = [x.lower() for x in spk_column]
                mismatch_cols = [x.lower() for x in mismatch_cols]
                mismatch_cols = [x for x in mismatch_cols if x not in spk_column]
                print('mismatch cols: ', mismatch_cols)

                for col in mismatch_cols:
                    print('appending to list...')

                    [list_mismatch.append
                        (
                            {
                                'TABLE_NAME': table_name,
                                'SPK_NAME': ', '.join(spk_column),
                                'SPK_VALUE': str(i),
                                'COLUMNS_MISMATCH': col,
                                'VALUES_MISMATCH': str({'snowflake': j, 'source': k}),
                                'INSERTDATETIME': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                            }
                        ) for i, j, k in
                        zip(df_mismatch[spk_column[0]], df_mismatch[col + '_df1'], df_mismatch[col + '_df2'])
                        if j != k and (pd.notna(j) or pd.notna(k))]

            else:
                print('no mismatches found...')
                continue

        except Exception as e:
            print(e)
            logging.exception(e, exc_info=True)

    try:

        df_snowflake_source_diff = pd.DataFrame(list_mismatch,
                                                columns=['TABLE_NAME', 'SPK_NAME',
                                                         'SPK_VALUE', 'COLUMNS_MISMATCH',
                                                         'VALUES_MISMATCH', 'INSERTDATETIME'])
        df_snowflake_source_diff.columns = df_snowflake_source_diff.columns.str.upper()
        df_snowflake_source_diff = df_snowflake_source_diff.sort_values(by=['TABLE_NAME', 'SPK_NAME', 'SPK_VALUE'])

        # filter out wid mismatches
        mask = (df_snowflake_source_diff['VALUES_MISMATCH'].str.contains("Timestamp|timestamp"))
        df_snowflake_source_diff = df_snowflake_source_diff[~mask]

        return df_snowflake_source_diff

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def write_snowflake(df_snowflake_source_diff):

    # write results to snowflake
    try:

        engine = create_engine(URL(
            user=sf_secret['snf_user'],
            password=sf_secret['snf_key'],
            account=sf_secret['snf_account'],
            warehouse=sf_secret['warehouse'],
            role='sysadmin',
            database='dev_tz',
            schema='public'
        ))

        connection = engine.connect().execution_options(stream_results=True)
        print('connected..')

        df_snowflake_source_diff.to_sql(name='yardi_validation_testing', con=connection, index=False, if_exists='append')
        print('df_snowflake_source_diff written to snowflake successfully...')

        connection.close()
        engine.dispose()

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def get_df_snowflake_source_diff_sample(df_yardi, df_snowflake_source_diff):

    try:

        df_counts = df_snowflake_source_diff.groupby('TABLE_NAME').count().reset_index()
        df_counts = df_counts[['TABLE_NAME', 'INSERTDATETIME']]
        df_counts = df_counts.rename(columns={"INSERTDATETIME": "MISMATCH_COUNTS"})
        df_counts = df_yardi.merge(df_counts, how='left', left_on='table_name', right_on='TABLE_NAME')
        df_counts = df_counts.drop('TABLE_NAME', axis=1)
        df_counts = df_counts.rename(columns={"table_name": "TABLE_NAME"})
        df_counts = df_counts[['TABLE_NAME', 'MISMATCH_COUNTS']]
        df_counts = df_counts.fillna(0)
        df_counts['MISMATCH_COUNTS'] = df_counts['MISMATCH_COUNTS'].astype('Int64')

        df_snowflake_source_diff_sample = df_snowflake_source_diff.groupby('TABLE_NAME').head(5).reset_index(drop=True)

        return df_snowflake_source_diff_sample, df_counts

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def highlight_rows(row):

    if row['MISMATCH_COUNTS'] != 0:
        return ['background-color: yellow'] * len(row)
    else:
        return ['background-color: white'] * len(row)


def apply_style(df_snowflake_source_diff_sample, df_counts):

    # style df
    df_counts_f = df_counts.reset_index(drop=True).style.apply(highlight_rows, axis=1).set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    df_counts_f = df_counts_f.hide()

    df_snowflake_source_diff_sample_f = df_snowflake_source_diff_sample.reset_index(drop=True).style.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    df_snowflake_source_diff_sample_f = df_snowflake_source_diff_sample_f.hide()

    return df_snowflake_source_diff_sample_f, df_counts_f


def send_email():

    try:
        df_yardi_tables = get_snowflake_yardi_tables()

    except Exception as e:
        print(e)

    try:
        df_yardi_cdc = get_yardi_cdc_cols()

    except Exception as e:
        print(e)

    try:
        df_yardi_tables_cdc = merge_snowflake_yardi(df_yardi_tables, df_yardi_cdc)

    except Exception as e:
        print(e)

    try:
        df_yardi_source = get_source_yardi(df_yardi_tables_cdc)

    except Exception as e:
        print(e)

    try:
        df_yardi = merge_source_yardi(df_yardi_tables_cdc, df_yardi_source)

    except Exception as e:
        print(e)

    try:
        df_snowflake_source_diff = compare_tables(df_yardi)

    except Exception as e:
        print(e)

    try:
        write_snowflake(df_snowflake_source_diff)

    except Exception as e:
        print(e)

    try:
        df_snowflake_source_diff_sample, df_counts = get_df_snowflake_source_diff_sample(df_yardi, df_snowflake_source_diff)

    except Exception as e:
        print(e)

    try:
        df_snowflake_source_diff_sample_f, df_counts_f = apply_style(df_snowflake_source_diff_sample, df_counts)

    except Exception as e:
        print(e)

    try:

        # send email
        date_today = date.today()
        obj = _get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        recipients = ['EDA-DataFactory@invitationhomes.com', 'EDA-EDW@invitationhomes.com',
                      'EDA-Leadership@invitationhomes.com', 'jeff.swerens@invitationhomes.com']

        # create MIME object
        msg = MIMEMultipart('alternative')

        smtp_body = """\
        <html>
        <head></head>
        <body>
        <h3>Daily Yardi Comparison</h3>
        <br>
        <h5>Notes</h5>
        <h5>-This is an automated email. See link to Github for more info:
        https://github.com/invitation-homes/datalake-airflow-jobs</h5>
        <br>
        <h4> daily mismatch counts:</h4>
        <br>
        {}
        <br>
        <h4> sample mismatches of each table:</h4>
        <br>
        {}
        <br>
        <h4> for a full list of today's mismatches, please use the following query:</h4>
        <br>
        select *
        from dev_tz.public.yardi_validation_testing
        where date(insertdatetime) = current_date()
        <br>
        </body>
        </html>
        """.format(df_counts_f.to_html(), df_snowflake_source_diff_sample_f.to_html())

        msg['Subject'] = f"Daily Yardi Comparison (PROD) - {date_today}"
        msg['X-Priority'] = '2'
        msg['From'] = smtp_from
        msg['To'] = ", ".join(recipients)
        mime_body = MIMEText(smtp_body, 'html')
        msg.attach(mime_body)

        # send mail and close smtplib object connection
        obj.sendmail(to_addrs=recipients, from_addr=smtp_from, msg=msg.as_string())
        obj.quit()
        print('send_email SUCCESS...')

    except Exception as e:
        print(e)


start_yardi_comparison = DummyOperator(
    task_id='start_yardi_comparison',
    dag=dag
)

daily_yardi_comparison_email = PythonOperator(
    task_id='daily_yardi_comparison_email',
    python_callable=send_email,
    provide_context=True,
    dag=dag
)

end_yardi_comparison = DummyOperator(
    task_id='end_yardi_comparison',
    dag=dag
)

start_yardi_comparison >> daily_yardi_comparison_email >> end_yardi_comparison
