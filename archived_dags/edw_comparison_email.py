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
import pendulum

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2023, 5, 1, tz="America/Chicago"),
    'provide_context': True,
    'retries': 2,
    'max_active_runs': 1,
}

dag = DAG(
    'datalake-edw-comparison-daily',
    default_args=default_args,
    catchup=False,
    schedule_interval='00 14 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=20)
)


# get boto3 client for required service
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

snf_audit = snowflake_audit()


def get_df_keys_cols():

    try:
        # get primary keys from tables
        pk_query = """show primary keys in schema prod_tz.edw;"""
        uk_query = """show unique keys in schema prod_tz.edw;"""
        cols_query = """show columns in schema prod_tz.edw;"""

        engine = create_engine(URL(
            user=sf_secret['snf_user'],
            password=sf_secret['snf_key'],
            account=sf_secret['snf_account'],
            warehouse=sf_secret['warehouse'],
            role='sysadmin',
        ))
        connection = engine.connect()

        df_pk = pd.read_sql(pk_query, connection)
        df_uk = pd.read_sql(uk_query, connection)
        df_cols = pd.read_sql(cols_query, connection)

        df_pk_grouped = df_pk.groupby('table_name').apply(lambda x: x['column_name'].unique()).reset_index()
        df_pk_grouped = pd.DataFrame(df_pk_grouped)
        df_pk_grouped = df_pk_grouped.rename(columns={'table_name': 'table_name', 0: 'pk_keys'})

        df_uk_grouped = df_uk.groupby('table_name').apply(lambda x: x['column_name'].unique()).reset_index()
        df_uk_grouped = pd.DataFrame(df_uk_grouped)
        df_uk_grouped = df_uk_grouped.rename(columns={'table_name': 'table_name', 0: 'uk_keys'})

        df_keys_grouped = df_pk_grouped.merge(df_uk_grouped, how='left', on='table_name')
        df_keys_grouped['pk_keys'] = df_keys_grouped['pk_keys'].fillna('')
        df_keys_grouped['uk_keys'] = df_keys_grouped['uk_keys'].fillna('')
        df_keys_grouped['final_keys'] = [i if str(j) == '' else j for i, j in zip(df_keys_grouped['pk_keys'],
                                                                                  df_keys_grouped['uk_keys'])]

        df_cols_grouped = df_cols.groupby('table_name').apply(lambda x: x['column_name'].unique()).reset_index()
        df_cols_grouped = pd.DataFrame(df_cols_grouped)
        df_cols_grouped = df_cols_grouped.rename(columns={'table_name': 'table_name', 0: 'columns'})

        mask = ((df_keys_grouped['table_name'] == 'DATABASECHANGELOGLOCK') | (df_keys_grouped['table_name'] == 'DATABASECHANGELOG'))
        df_keys_grouped = df_keys_grouped[~mask]

        mask = ((df_cols_grouped['table_name'] == 'DATABASECHANGELOGLOCK') | (df_cols_grouped['table_name'] == 'DATABASECHANGELOG'))
        df_cols_grouped = df_cols_grouped[~mask]

        df_keys_cols = df_keys_grouped.merge(df_cols_grouped, how='inner', on='table_name')
        df_keys_cols.columns = [x.lower() for x in df_keys_cols.columns]

        connection.close()
        engine.dispose()

        return df_keys_cols

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def compare_tables(df_keys_cols):

    engine = create_engine(URL(
        user=sf_secret['snf_user'],
        password=sf_secret['snf_key'],
        account=sf_secret['snf_account'],
        warehouse=sf_secret['warehouse'],
        role='sysadmin',
    ))
    connection = engine.connect().execution_options(stream_results=True)

    list_mismatch = []
    for i, row in df_keys_cols.iterrows():

        try:
            table_name = row['table_name']

            if table_name == 'DIMPRODUCTTYPE2':
                spk_name = ['PROPERTYSPK', 'UNITSPK', 'ROWSTARTDATE', 'ROWENDDATE', 'ROWISCURRENT']
            else:
                spk_name = row['final_keys']

            columns = row['columns']
            print('table name: ', table_name)
            print('spk name: ', spk_name)

            join_keys_query = 'edw.{spk_name} = rep.{spk_name}'.format(spk_name=spk_name[0])

            if len(spk_name) > 1:

                for s in spk_name[1:]:

                    join_keys_query = join_keys_query + ' and edw.{spk_name} = rep.{spk_name}'.format(spk_name=s)

            else:
                pass

            spk_order_query_edw = 'edw.{spk_column}'.format(spk_column=spk_name[0])

            if len(spk_name) > 1:

                for s in spk_name[1:]:
                    spk_order_query_edw = spk_order_query_edw + ', edw.{spk_name}'.format(spk_name=s)

            else:
                pass

            spk_order_query_rep = 'rep.{spk_column}'.format(spk_column=spk_name[0])

            if len(spk_name) > 1:

                for s in spk_name[1:]:
                    spk_order_query_rep = spk_order_query_rep + ', rep.{spk_name}'.format(spk_name=s)

            else:
                pass

            if ('W_INSERTDATETIME' and 'W_UPDATEDATETIME') in columns:

                edw_query = """
                            select edw.* exclude (W_INSERTDATETIME, W_UPDATEDATETIME)
                            from prod_tz.edw.{table_name} edw
                            inner join prod_tz.edw_dbo_replica.{table_name} rep
                            on """.format(table_name=table_name) + join_keys_query + """
                            where (edw.W_INSERTDATETIME <= dateadd(day, -2, current_timestamp())
                            and edw.W_UPDATEDATETIME <= dateadd(day, -2, current_timestamp()))
                            and (rep.W_INSERTDATETIME <= dateadd(day, -2, current_timestamp())
                            and rep.W_UPDATEDATETIME <= dateadd(day, -2, current_timestamp()))
                            order by edw.W_UPDATEDATETIME desc
                            limit 50000
                            ;"""

                rep_query = """
                            select rep.* exclude (W_INSERTDATETIME, W_UPDATEDATETIME)
                            from prod_tz.edw_dbo_replica.{table_name} rep
                            inner join prod_tz.edw.{table_name} edw
                            on """.format(table_name=table_name) + join_keys_query + """
                            where (rep.W_INSERTDATETIME <= dateadd(day, -2, current_timestamp())
                            and rep.W_UPDATEDATETIME <= dateadd(day, -2, current_timestamp()))
                            and (edw.W_INSERTDATETIME <= dateadd(day, -2, current_timestamp())
                            and edw.W_UPDATEDATETIME <= dateadd(day, -2, current_timestamp()))
                            order by rep.W_UPDATEDATETIME desc
                            limit 50000
                            ;"""

            elif ('INSERTDATETIME' and 'UPDATEDATETIME') in columns:

                edw_query = """
                            select edw.* exclude (INSERTDATETIME, UPDATEDATETIME)
                            from prod_tz.edw.{table_name} edw
                            inner join prod_tz.edw_dbo_replica.{table_name} rep
                            on """.format(table_name=table_name) + join_keys_query + """
                            where (edw.INSERTDATETIME <= dateadd(day, -2, current_timestamp())
                            and edw.UPDATEDATETIME <= dateadd(day, -2, current_timestamp()))
                            and (rep.INSERTDATETIME <= dateadd(day, -2, current_timestamp())
                            and rep.UPDATEDATETIME <= dateadd(day, -2, current_timestamp()))
                            order by edw.UPDATEDATETIME desc
                            limit 50000
                            ;"""

                rep_query = """
                            select rep.* exclude (INSERTDATETIME, UPDATEDATETIME)
                            from prod_tz.edw_dbo_replica.{table_name} rep
                            inner join prod_tz.edw.{table_name} edw
                            on """.format(table_name=table_name) + join_keys_query + """
                            where (rep.INSERTDATETIME <= dateadd(day, -2, current_timestamp())
                            and rep.UPDATEDATETIME <= dateadd(day, -2, current_timestamp()))
                            and (edw.INSERTDATETIME <= dateadd(day, -2, current_timestamp())
                            and edw.UPDATEDATETIME <= dateadd(day, -2, current_timestamp()))
                            order by rep.UPDATEDATETIME desc
                            limit 50000
                            ;"""

            else:

                print('no insert/update timestamps found...')
                edw_query = """
                            select edw.*
                            from prod_tz.edw.{table_name} edw
                            inner join prod_tz.edw_dbo_replica.{table_name} rep
                            on """.format(table_name=table_name) + join_keys_query + """
                            order by {spk_order_query_edw} desc
                            limit 50000
                            ;""".format(spk_order_query_edw=spk_order_query_edw)

                rep_query = """
                            select rep.*
                            from prod_tz.edw_dbo_replica.{table_name} rep
                            inner join prod_tz.edw.{table_name} edw
                            on """.format(table_name=table_name) + join_keys_query + """
                            order by {spk_order_query_rep} desc
                            limit 50000
                            ;""".format(spk_order_query_rep=spk_order_query_rep)

        except Exception as e:
            print(e)
            logging.exception(e, exc_info=True)

        try:
            print('beginning edw/replica queries...')
            df_edw = pd.read_sql(edw_query, connection)
            df_rep = pd.read_sql(rep_query, connection)
            df_edw = df_edw.astype('string')
            df_rep = df_rep.astype('string')
            df_edw = df_edw.fillna('')
            df_rep = df_rep.fillna('')

            print('queries done...')

            compare = datacompy.Compare(df_edw, df_rep,
                                        join_columns=spk_name,
                                        df1_name='edw',
                                        df2_name='rep',
                                        ignore_spaces=True)

            df_mismatch = compare.all_mismatch(ignore_matching_cols=True)
            df_mismatch = df_mismatch.iloc[:100]
            print('datacompy comparison done...')
            print('df_mismatch.shape :', df_mismatch.shape)
            print(df_mismatch.head())
            mismatch_cols = list(df_mismatch.columns)
            mismatch_cols = [x.replace('_df1', '').replace('_df2', '') for x in mismatch_cols]
            mismatch_cols = list(set(mismatch_cols))
            spk_name = [x.lower() for x in spk_name]
            mismatch_cols = [x.lower() for x in mismatch_cols]
            mismatch_cols = [x for x in mismatch_cols if x not in spk_name]

        except Exception as e:
            print(e)
            logging.exception(e, exc_info=True)

        try:

            for col in mismatch_cols:

                [list_mismatch.append
                    (
                        {
                            'TABLE_NAME': table_name,
                            'SPK_NAME': ', '.join(spk_name),
                            'SPK_VALUE': str(i),
                            'COLUMNS_MISMATCH': col,
                            'VALUES_MISMATCH': str({'edw': j, 'rep': k}),
                            'INSERTDATETIME': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                        }
                    ) for i, j, k in zip(df_mismatch[spk_name[0]], df_mismatch[col + '_df1'],
                                         df_mismatch[col + '_df2'])
                    if j != k and (pd.notna(j) or pd.notna(k))]
            print('appended to list...')

        except Exception as e:
            print(e)
            logging.exception(e, exc_info=True)

    try:

        print('list mismatch: ', list_mismatch)
        df_edw_replica_diff = pd.DataFrame(list_mismatch,
                                           columns=['TABLE_NAME', 'SPK_NAME',
                                                    'SPK_VALUE', 'COLUMNS_MISMATCH',
                                                    'VALUES_MISMATCH', 'INSERTDATETIME'])
        df_edw_replica_diff.columns = df_edw_replica_diff.columns.str.upper()
        df_edw_replica_diff = df_edw_replica_diff.sort_values(by=['TABLE_NAME', 'SPK_NAME', 'SPK_VALUE'])

        # filter out wid mismatches
        mask = (df_edw_replica_diff['COLUMNS_MISMATCH'].str.contains("Wid|wid|WID"))
        df_edw_replica_diff = df_edw_replica_diff[~mask]

        connection.close()
        engine.dispose()

        return df_edw_replica_diff

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def write_snowflake(df_edw_replica_diff):

    # write results to snowflake:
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

        df_edw_replica_diff.to_sql(name='edw_validation_testing', con=connection, index=False, if_exists='append')
        print('df_edw_replica_diff written to snowflake successfully...')

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def get_df_edw_replica_diff_sample(df_edw_replica_diff, df_keys_cols):

    try:

        df_counts = df_edw_replica_diff.groupby('TABLE_NAME').count().reset_index()
        df_counts = df_counts[['TABLE_NAME', 'INSERTDATETIME']]
        df_counts = df_counts.rename(columns={"INSERTDATETIME": "MISMATCH_COUNTS"})
        df_counts = df_keys_cols.merge(df_counts, how='left', left_on='table_name', right_on='TABLE_NAME')
        df_counts = df_counts.drop('TABLE_NAME', axis=1)
        df_counts = df_counts.rename(columns={"table_name": "TABLE_NAME"})
        df_counts = df_counts[['TABLE_NAME', 'MISMATCH_COUNTS']]
        df_counts = df_counts.fillna(0)
        df_counts['MISMATCH_COUNTS'] = df_counts['MISMATCH_COUNTS'].astype('Int64')
        print(df_counts)

        df_edw_replica_diff_sample = df_edw_replica_diff.groupby('TABLE_NAME').head(5).reset_index(drop=True)

        return df_edw_replica_diff_sample, df_counts

    except Exception as e:
        print(e)
        logging.exception(e, exc_info=True)


def highlight_rows(row):

    if row['MISMATCH_COUNTS'] != 0:
        return ['background-color: yellow'] * len(row)
    else:
        return ['background-color: white'] * len(row)


def apply_style(df_edw_replica_diff_sample, df_counts):

    # style df
    df_edw_replica_diff_sample_f = df_edw_replica_diff_sample.reset_index(drop=True).style.set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    df_edw_replica_diff_sample_f = df_edw_replica_diff_sample_f.hide()

    df_counts_f = df_counts.reset_index(drop=True).style.apply(highlight_rows, axis=1).set_properties(
        **{'text-align': 'left', 'border': '1.3px solid black'})
    df_counts_f = df_counts_f.hide()

    return df_edw_replica_diff_sample_f, df_counts_f


def send_email():

    try:
        df_keys_cols = get_df_keys_cols()

    except Exception as e:
        print(e)

    df_edw_replica_diff = compare_tables(df_keys_cols)

    try:
        write_snowflake(df_edw_replica_diff)

    except Exception as e:
        print(e)

    try:
        df_edw_replica_diff_sample, df_counts = get_df_edw_replica_diff_sample(df_edw_replica_diff, df_keys_cols)

    except Exception as e:
        print(e)

    try:
        df_edw_replica_diff_sample_f, df_counts_f = apply_style(df_edw_replica_diff_sample, df_counts)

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
        <h3>Daily EDW Comparison</h3>
        <br>
        <h5>Notes:</h5>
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
        from dev_tz.public.edw_validation_testing
        where date(insertdatetime) = current_date()
        <br>
        </body>
        </html>
        """.format(df_counts_f.to_html(), df_edw_replica_diff_sample_f.to_html())

        msg['Subject'] = f"Daily EDW Comparison (PROD) - {date_today}"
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


start_comparison = DummyOperator(
    task_id='start_comparison',
    dag=dag
)

comparison_email = PythonOperator(
    task_id='daily_comparison_email',
    python_callable=send_email,
    provide_context=True,
    dag=dag
)

end_comparison = DummyOperator(
    task_id='end_comparison',
    dag=dag
)


start_comparison >> comparison_email >> end_comparison
