import logging
import smtplib
from datetime import date, datetime, timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from custom.common.aws_utility import aws_utility
import pandas as pd
import snowflake.connector
from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python_operator import PythonOperator
from custom.common.email_alert import email_alert
import re
import requests
import json
from snowflake.connector.pandas_tools import write_pandas
from airflow.models import Variable
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2022, 5, 24),
    'provide_context': True,
    'retries': 0,
    'max_active_runs': 1,
}

dag = DAG(
    'daily-objects-tracking',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 9 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=240)
)


def _get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def execute_snowflake_query(query=None, data=None, table_name=None, key_columns=None):
    logging.info('Getting env info')
    env_value = Variable.get("env")
    logging.info('Getting snowflake variables')
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')

    private_key_bytes = ssm_params.get('/users/snowflake/account/user/private_key').encode('utf-8')
    private_key_password = ssm_params.get('/users/snowflake/account/user/private_key_password').encode('utf-8')

    p_key = serialization.load_pem_private_key(
        private_key_bytes,
        password=private_key_password,
        backend=default_backend()
    )

    private_key = p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )

    env_var = {
        'env': env_value,
        'snf_account': ssm_params.get('/users/snowflake/account'),
        'snf_user': ssm_params.get('/users/snowflake/account/user'),
        'snf_key': private_key
    }

    if env_value.upper() in ["DEV", "QA"]:
        env_var['warehouse'] = 'SVC_ETL_XS_WAREHOUSE'
    elif env_value.upper() == "PROD":
        env_var['warehouse'] = 'SVC_PROD_ETL_XS_WAREHOUSE'

    env_var['database'] = 'QUALITY'
    logging.info(env_value)
    env_var['schema'] = env_value
    env_var['role'] = "SVC_ADHOC_DML_ROLE"

    conn = snowflake.connector.connect(
        user=env_var['snf_user'],
        account=env_var['snf_account'],
        warehouse=env_var['warehouse'],
        database=env_var['database'],
        schema=env_var['schema'],
        role=env_var['role'],
        private_key=env_var['snf_key']
    )
    cursor = conn.cursor()
    if data is not None and not data.empty:

        staging_table_name = f"{table_name}_STAGE"
        temporary_table_query = f"CREATE TEMPORARY TABLE {staging_table_name} as select top 1 * from {table_name}"
        cursor.execute(temporary_table_query)
        truncate_query = f"TRUNCATE TABLE {staging_table_name}"
        cursor.execute(truncate_query)
        success, nchunks, nrows, _ = write_pandas(
            conn, data, staging_table_name)

        if success:
            logging.info(
                f"Data inserted successfully in {nchunks} chunks with a total of {nrows} rows.")

            merge_sql = f"""
                MERGE INTO {table_name} AS target
                USING (
                    SELECT DISTINCT {', '.join(data.columns)}
                    FROM {staging_table_name}
                ) AS source
                ON {' AND '.join([f'target.{col} = source.{col}' for col in key_columns])}
                WHEN MATCHED THEN
                    UPDATE SET {', '.join([f'target.{col} = source.{col}' for col in data.columns if col not in key_columns])}
                WHEN NOT MATCHED THEN
                    INSERT ({', '.join(data.columns)})
                    VALUES ({', '.join([f'source.{col}' for col in data.columns])})
                """
            # Execute the merge statement
            cursor = conn.cursor()
            try:
                logging.info(merge_sql)
                cursor.execute(merge_sql)
            except Exception as e:
                logging.error(e)
            cursor.close()

        else:
            logging.info("Failed to insert data.")

        # Close the connection
        conn.close()
    else:
        cursor.execute(query)
    # Fetch the results
    results = cursor.fetchall()
    return results


def get_databases():
    select_query = "SELECT database_name FROM SNOWFLAKE.INFORMATION_SCHEMA.DATABASES where database_name != 'TRUAUDIENCE_IDENTITY_RESOLUTION_AND_ENRICHMENT';"
    results = execute_snowflake_query(query=select_query)
    databases = [result[0].strip("'") for result in results]
    return databases


def get_recent_tables(env, database, days=1):
    select_query = f"""
        SELECT TABLE_CATALOG as OBJECT_CATALOG, TABLE_SCHEMA AS SCHEMA, TABLE_NAME AS OBJECT_NAME, TABLE_OWNER AS OBJECT_OWNER, TABLE_TYPE AS OBJECT_TYPE, IS_TRANSIENT, CREATED::DATE AS CREATED_DATE, LAST_DDL::DATE AS LAST_ALTERED_DATE, LAST_DDL_BY, IS_DYNAMIC
        FROM {database}.INFORMATION_SCHEMA.TABLES
        WHERE (CREATED_DATE >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
        AND CREATED_DATE < CURRENT_DATE() OR (LAST_ALTERED_DATE >= DATEADD(DAY, -{days}-4, CURRENT_DATE()) AND LAST_ALTERED_DATE < CURRENT_DATE()))
        AND IS_DYNAMIC = 'NO' AND TABLE_TYPE = 'BASE TABLE' ;
    """
    results = execute_snowflake_query(query=select_query)

    df = pd.DataFrame(results, columns=[
        'OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER', 'OBJECT_TYPE',
        'IS_TRANSIENT', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY', 'IS_DYNAMIC'
    ])
    sorted_df = df.sort_values(by='CREATED_DATE', ascending=False)
    sorted_df.reset_index(drop=True, inplace=True)
    sorted_df.index = pd.RangeIndex(start=1, stop=len(sorted_df) + 1)

    lineage_df_tables = get_lineage('Tables', 'Table', env, database)

    # Ensure the relevant columns are strings
    sorted_df['OBJECT_NAME'] = sorted_df['OBJECT_NAME'].astype(str)
    lineage_df_tables['OBJECT_NAME'] = lineage_df_tables['OBJECT_NAME'].astype(
        str)
    lineage_df_tables['UPSTREAM_LINEAGE'] = lineage_df_tables['UPSTREAM_LINEAGE'].astype(
        str)

    # Define common columns
    common_columns = ['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME']

    # Check if common columns exist in both DataFrames
    if not set(common_columns).issubset(lineage_df_tables.columns) or not set(common_columns).issubset(sorted_df.columns):
        raise ValueError(
            "Missing columns for merging. Ensure both DataFrames have: ", common_columns)

    # Selected columns to merge
    selected_columns = {
        'lineage_df_tables': ['UPSTREAM_LINEAGE'],
        'sorted_df': [
            'OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER', 'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY'
        ]
    }

    # Merge DataFrames on the specified columns and select desired columns
    merged_df = lineage_df_tables.merge(sorted_df, on=common_columns, how='right')[
        list(selected_columns.values())[0] + list(selected_columns.values())[1]]
    merged_df = merged_df.drop_duplicates()
    # Filter based on conditions
    dev_prod_lineage_df = merged_df[
        ((merged_df['OBJECT_CATALOG'].str.lower().str.startswith('dev')) &
         (merged_df['UPSTREAM_LINEAGE'].str.lower().str.startswith('prod'))) |
        ((merged_df['OBJECT_CATALOG'].str.lower().str.startswith('prod')) &
         (merged_df['UPSTREAM_LINEAGE'].str.lower().str.startswith('dev')))
    ]

    dev_prod_lineage_df = dev_prod_lineage_df[[
        'OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER', 'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY', 'UPSTREAM_LINEAGE'
    ]]

    return merged_df, dev_prod_lineage_df


def get_recent_views(env, database, days=1):
    select_query = f"""
            SELECT TABLE_CATALOG AS OBJECT_CATALOG, TABLE_SCHEMA AS SCHEMA, TABLE_NAME AS OBJECT_NAME, TABLE_OWNER AS OBJECT_OWNER, 'VIEW' AS OBJECT_TYPE, IS_UPDATABLE, IS_SECURE, CREATED::DATE AS CREATED_DATE, LAST_DDL::DATE AS LAST_ALTERED_DATE, LAST_DDL_BY
            FROM {database}.INFORMATION_SCHEMA.VIEWS
            WHERE CREATED_DATE >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
            AND CREATED_DATE < CURRENT_DATE() OR (LAST_ALTERED_DATE >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
        AND LAST_ALTERED_DATE < CURRENT_DATE());
        """
    results = execute_snowflake_query(query=select_query)

    df = pd.DataFrame(results, columns=['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER',
                      'OBJECT_TYPE', 'IS_UPDATABLE', 'IS_SECURE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY'])
    sorted_df = df.sort_values(by='CREATED_DATE', ascending=False)
    sorted_df.reset_index(drop=True, inplace=True)
    sorted_df.index = pd.RangeIndex(start=1, stop=len(sorted_df) + 1)

    # Define common columns
    common_columns = ['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME']
    lineage_df_views = get_lineage('Views', 'View', env, database)
    # Check if common columns exist in both DataFrames
    if not set(common_columns).issubset(lineage_df_views.columns) or not set(common_columns).issubset(sorted_df.columns):
        raise ValueError(
            "Missing columns for merging. Ensure both DataFrames have: ", common_columns)

    # Selected columns to merge
    selected_columns = {
        'lineage_df_views': ['UPSTREAM_LINEAGE'],
        'sorted_df': ['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER', 'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY']
    }

    # Merge DataFrames on the specified columns and select desired columns
    merged_df = lineage_df_views.merge(sorted_df, on=common_columns, how='right')[
        list(selected_columns.values())[0] + list(selected_columns.values())[1]]
    merged_df = merged_df.drop_duplicates()

    dev_prod_lineage_df = merged_df[
        ((merged_df['OBJECT_CATALOG'].str.lower().str.startswith('dev')) &
         (merged_df['UPSTREAM_LINEAGE'].str.lower().str.startswith('prod'))) |
        ((merged_df['OBJECT_CATALOG'].str.lower().str.startswith('prod')) &
         (merged_df['UPSTREAM_LINEAGE'].str.lower().str.startswith('dev')))
    ]

    dev_prod_lineage_df = dev_prod_lineage_df[[
        'OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER', 'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY', 'UPSTREAM_LINEAGE'
    ]]
    return merged_df, dev_prod_lineage_df


def get_recent_dynamic_tables(env, database, days=1):
    select_query = f"""
        SELECT TABLE_CATALOG as OBJECT_CATALOG, TABLE_SCHEMA AS SCHEMA, TABLE_NAME AS OBJECT_NAME, TABLE_OWNER AS OBJECT_OWNER, TABLE_TYPE AS OBJECT_TYPE, IS_TRANSIENT, CREATED::DATE AS CREATED_DATE, LAST_DDL::DATE AS LAST_ALTERED_DATE, LAST_DDL_BY, IS_DYNAMIC
        FROM {database}.INFORMATION_SCHEMA.TABLES
        WHERE (CREATED_DATE >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
        AND CREATED_DATE < CURRENT_DATE() OR (LAST_ALTERED_DATE >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
        AND LAST_ALTERED_DATE < CURRENT_DATE())) AND IS_DYNAMIC = 'YES' AND TABLE_TYPE = 'BASE TABLE';
    """
    results = execute_snowflake_query(query=select_query)

    df = pd.DataFrame(results, columns=[
        'OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER', 'OBJECT_TYPE',
        'IS_TRANSIENT', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY', 'IS_DYNAMIC'
    ])
    sorted_df = df.sort_values(by='CREATED_DATE', ascending=False)
    sorted_df.reset_index(drop=True, inplace=True)
    sorted_df.index = pd.RangeIndex(start=1, stop=len(sorted_df) + 1)

    lineage_df_tables = get_lineage('Tables', 'Table', env, database)

    # Ensure the relevant columns are strings
    sorted_df['OBJECT_NAME'] = sorted_df['OBJECT_NAME'].astype(str)
    lineage_df_tables['OBJECT_NAME'] = lineage_df_tables['OBJECT_NAME'].astype(
        str)
    lineage_df_tables['UPSTREAM_LINEAGE'] = lineage_df_tables['UPSTREAM_LINEAGE'].astype(
        str)

    # Define common columns
    common_columns = ['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME']

    # Check if common columns exist in both DataFrames
    if not set(common_columns).issubset(lineage_df_tables.columns) or not set(common_columns).issubset(sorted_df.columns):
        raise ValueError(
            "Missing columns for merging. Ensure both DataFrames have: ", common_columns)

    # Selected columns to merge
    selected_columns = {
        'lineage_df_tables': ['UPSTREAM_LINEAGE'],
        'sorted_df': [
            'OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER', 'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY'
        ]
    }

    # Merge DataFrames on the specified columns and select desired columns
    merged_df = lineage_df_tables.merge(sorted_df, on=common_columns, how='right')[
        list(selected_columns.values())[0] + list(selected_columns.values())[1]]
    merged_df = merged_df.drop_duplicates()
    # Filter based on conditions
    dev_prod_lineage_df = merged_df[
        ((merged_df['OBJECT_CATALOG'].str.lower().str.startswith('dev')) &
         (merged_df['UPSTREAM_LINEAGE'].str.lower().str.startswith('prod'))) |
        ((merged_df['OBJECT_CATALOG'].str.lower().str.startswith('prod')) &
         (merged_df['UPSTREAM_LINEAGE'].str.lower().str.startswith('dev')))
    ]

    dev_prod_lineage_df = dev_prod_lineage_df[[
        'OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER', 'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY', 'UPSTREAM_LINEAGE'
    ]]

    return merged_df, dev_prod_lineage_df


def get_recent_procedures(env, database, days=1):
    select_query = f"""
            SELECT PROCEDURE_CATALOG, PROCEDURE_SCHEMA, PROCEDURE_NAME, PROCEDURE_OWNER, PROCEDURE_LANGUAGE, CREATED::DATE AS CREATED_DATE, LAST_ALTERED::DATE AS LAST_ALTERED_DATE
            FROM {database}.INFORMATION_SCHEMA.PROCEDURES
            WHERE CREATED_DATE >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
            AND CREATED_DATE < CURRENT_DATE() OR (LAST_ALTERED_DATE >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
        AND LAST_ALTERED_DATE < CURRENT_DATE());
        """
    results = execute_snowflake_query(query=select_query)
    # lineage_df_dynamic_tables = get_lineage('procedures', {database}, table_name=df['TABLE_NAME'], table_schema=df['TABLE_SCHEMA'],table_catalog=df['TABLE_CATALOG'])

    df = pd.DataFrame(results, columns=['PROCEDURE_CATALOG', 'PROCEDURE_SCHEMA', 'PROCEDURE_NAME',
                      'PROCEDURE_OWNER', 'PROCEDURE_LANGUAGE', 'CREATED_DATE', 'LAST_ALTERED_DATE'])
    sorted_df = df.sort_values(by='CREATED_DATE', ascending=False)
    sorted_df.reset_index(drop=True, inplace=True)
    sorted_df.index = pd.RangeIndex(start=1, stop=len(sorted_df) + 1)

    return sorted_df


databases = get_databases()


def get_lineage(object_type, lineage_object_type, env, database, days=1):
    lineage_data = []  # List to store lineage data
    ssm_client = aws_utility.create_client('ssm')
    atlan_api_key = aws_utility.get_param_value(ssm_client, '/atlan/api_key')
    atlan_base_URL = aws_utility.get_param_value(ssm_client, '/atlan/baseUrl')

    columns = ['OBJECT_NAME', 'SCHEMA', 'OBJECT_CATALOG', 'TYPE', 'UPSTREAM_LINEAGE']

    select_query = f"""
        SELECT TABLE_CATALOG AS OBJECT_CATALOG, TABLE_SCHEMA AS SCHEMA, TABLE_NAME AS OBJECT_NAME
        FROM {database}.INFORMATION_SCHEMA.{object_type}
        WHERE CREATED >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
        AND CREATED < CURRENT_DATE() OR (LAST_ALTERED >= DATEADD(DAY, -{days}-4, CURRENT_DATE())
        AND LAST_ALTERED < CURRENT_DATE());
    """

    results = execute_snowflake_query(query=select_query)

    for result in results:
        table_catalog = result[0]
        table_schema = result[1]
        table_name = result[2]

        if env == 'DEV':
            qualified_name = f"default/snowflake/1695644311/{table_catalog}/{table_schema}/{table_name}"
        elif env == 'QA':
            qualified_name = f"default/snowflake/1695644311/{table_catalog}/{table_schema}/{table_name}"
        elif env == 'PROD':
            qualified_name = f"default/snowflake/1696243581/{table_catalog}/{table_schema}/{table_name}"
        else:
            qualified_name = f"default/snowflake/1695644311/{table_catalog}/{table_schema}/{table_name}"
        try:
            # Construct the correct search URL
            search_url = f"{atlan_base_URL}/api/meta/search/indexsearch"

            # Construct the search payload with required fields
            search_payload = {
                "dsl": {
                    "from": 0,
                    "size": 1000,
                    "query": {
                        "bool": {
                            "must": [
                                {"term": {"__typeName.keyword": lineage_object_type}},
                                {"term": {"qualifiedName": qualified_name}}
                            ]
                        }
                    }
                }
            }

            # Set headers, including the Authorization with the API key
            headers = {
                'Content-Type': 'application/json',
                'Authorization': f'Bearer {atlan_api_key}'
            }

            # Send the POST request to the Atlan API
            search_response = requests.post(search_url, headers=headers, json=search_payload)

            # Handle errors or log information if the request fails
            if search_response.status_code != 200:
                logging.error("No Response")
            search_result = search_response.json()

            # Check if the search returned a valid GUID
            if search_result.get('approximateCount', 0) == 0:
                logging.info(f"No GUID found for {qualified_name}, skipping.")
                continue

            # Extract the GUID from the search result
            source_table_guid = search_result['entities'][0]['guid']
            logging.info(f"GUID found for {qualified_name}: {source_table_guid}")

            # Fetch lineage data using the GUID
            lineage_url = f"{atlan_base_URL}/api/meta/lineage/getlineage"
            lineage_payload = json.dumps({
                "guid": source_table_guid,
                "depth": 1,
                "hideProcess": True,
                "direction": "INPUT"
            })

            lineage_response = requests.post(lineage_url, headers=headers, data=lineage_payload)
            lineage_result = lineage_response.json()

            # Process lineage data if available
            if 'relations' in lineage_result and 'guidEntityMap' in lineage_result:
                guid_entity_map = lineage_result['guidEntityMap']
                relations = lineage_result['relations']

                for relation in relations:
                    from_entity_id = relation['fromEntityId']
                    to_entity_id = relation['toEntityId']

                    from_entity = guid_entity_map[from_entity_id]
                    to_entity = guid_entity_map[to_entity_id]

                    from_lineage = ".".join(
                        from_entity['attributes']['qualifiedName'].split("/")[3:])

                    lineage_data.append({
                        'OBJECT_NAME': to_entity['attributes']['name'],
                        'SCHEMA': to_entity['attributes']['qualifiedName'].split("/")[4],
                        'OBJECT_CATALOG': to_entity['attributes']['qualifiedName'].split("/")[3],
                        'TYPE': to_entity['typeName'],
                        'UPSTREAM_LINEAGE': from_lineage,
                    })
            else:
                logging.info(f"No lineage data found for {qualified_name}")

        except Exception as e:
            logging.error(f"Skipping table {qualified_name} (retrieval error): {e}")
            pass

    lineage_df = pd.DataFrame(lineage_data, columns=columns)
    lineage_df = lineage_df.loc[lineage_df['TYPE'].isin(['Table', 'View'])]
    return lineage_df


def send_email():
    yest = date.today() - timedelta(days=1)
    databases = get_databases()

    # Initialize DataFrames for each environment and object type
    envs = ['PROD', 'QA', 'DEV', 'OTHERS']
    dft = {env: pd.DataFrame(columns=['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER',
                             'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY']) for env in envs}
    dfdt = {env: pd.DataFrame(columns=['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER',
                              'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY']) for env in envs}
    dfv = {env: pd.DataFrame(columns=['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER',
                             'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY']) for env in envs}
    dfp = {env: pd.DataFrame(columns=['PROCEDURE_CATALOG', 'PROCEDURE_SCHEMA', 'PROCEDURE_NAME',
                             'PROCEDURE_OWNER', 'PROCEDURE_LANGUAGE', 'CREATED_DATE', 'LAST_ALTERED_DATE']) for env in envs}
    df_cross = {env: pd.DataFrame(columns=['OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'OBJECT_OWNER',
                                  'OBJECT_TYPE', 'CREATED_DATE', 'LAST_ALTERED_DATE', 'LAST_DDL_BY', 'UPSTREAM_LINEAGE']) for env in envs}

    # Populate DataFrames with data from databases
    for db_name in databases:
        env = db_name.split('_')[0].upper()
        if env not in envs:
            env = 'OTHERS'
        try:
            recent_tables, cross_lineage_tables = get_recent_tables(
                env, db_name)
            if len(recent_tables) > 0:
                dft[env] = pd.concat(
                    [dft[env], recent_tables], ignore_index=True)
            if len(cross_lineage_tables) > 0:
                df_cross[env] = pd.concat(
                    [df_cross[env], cross_lineage_tables], ignore_index=True)
        except pd.errors.EmptyDataError:
            pass

        try:
            recent_dynamic_tables, cross_lineage_dynamic_tables = get_recent_dynamic_tables(
                env, db_name)
            if len(recent_dynamic_tables) > 0:
                dfdt[env] = pd.concat(
                    [dfdt[env], recent_dynamic_tables], ignore_index=True)
            if len(cross_lineage_dynamic_tables) > 0:
                df_cross[env] = pd.concat(
                    [df_cross[env], cross_lineage_dynamic_tables], ignore_index=True)
        except pd.errors.EmptyDataError:
            pass

        try:
            recent_views, cross_lineage_views = get_recent_views(env, db_name)
            if len(recent_views) > 0:
                dfv[env] = pd.concat(
                    [dfv[env], recent_views], ignore_index=True)
            if len(cross_lineage_views) > 0:
                df_cross[env] = pd.concat(
                    [df_cross[env], cross_lineage_views], ignore_index=True)
        except pd.errors.EmptyDataError:
            pass

        try:
            recent_procs = get_recent_procedures(env, db_name)
            if len(recent_procs) > 0:
                dfp[env] = pd.concat(
                    [dfp[env], recent_procs], ignore_index=True)
        except pd.errors.EmptyDataError:
            pass

    # Generate summary table with counts of objects
    summary_data = {
        'Environment': [],
        'Cross_lineage': [],
        'Tables': [],
        'Dynamic Tables': [],
        'Views': [],
        'Procedures': []
    }
    for env in envs:
        summary_data['Environment'].append(env)
        summary_data['Cross_lineage'].append(len(df_cross[env]))
        summary_data['Tables'].append(len(dft[env]))
        summary_data['Dynamic Tables'].append(len(dfdt[env]))
        summary_data['Views'].append(len(dfv[env]))
        summary_data['Procedures'].append(len(dfp[env]))
    summary_df = pd.DataFrame(summary_data)

    # Generate HTML content for all environments
    smtp_body = f"""\
    <html>
    <head></head>
    <body>
    <h3>Daily Objects Report - {yest}</h3>
    <h3>Summary</h3>
    {summary_df.to_html()}
    """

    # Append details for each environment
    for env in envs:
        smtp_body += f"""
        <h3>Cross lineage Report - {env}-{yest}</h3>
        {df_cross[env].to_html()}
        <h3>Table list</h3>
        """
        if env == 'DEV':
            # Highlight PROD in DEV env
            highlighted_dfdt = re.sub(
                r'PROD', '<b>PROD</b>', dfdt[env].to_html(), flags=re.IGNORECASE)
            smtp_body += f"""
            {dft[env].to_html()}
            <h3>Dynamic Table list</h3>
            <h3>{highlighted_dfdt}</h3>
            <h3>View list</h3>
            {dfv[env].to_html()}
            <h3>Procedure list</h3>
            {dfp[env].to_html()}
            """
        elif env == 'PROD':
            # Highlight DEV in PROD env
            highlighted_dfdt = re.sub(
                r'DEV', '<b>DEV</b>', dfdt[env].to_html(), flags=re.IGNORECASE)
            smtp_body += f"""
            {dft[env].to_html()}
            <h3>Dynamic Table list</h3>
            <h3>{highlighted_dfdt}</h3>
            <h3>View list</h3>
            {dfv[env].to_html()}
            <h3>Procedure list</h3>
            {dfp[env].to_html()}
            """

        for df in [dft, dfdt, dfv, df_cross]:
            for date_col in ['CREATED_DATE', 'LAST_ALTERED_DATE']:
                # Convert date columns to datetime format, coercing errors to NaT
                df[env][date_col] = pd.to_datetime(df[env][date_col], errors='coerce')

                # Format timestamps as strings if they were in milliseconds/nanoseconds
                df[env][date_col] = df[env][date_col].dt.strftime('%Y-%m-%d %H:%M:%S')

            # Convert all other non-date columns' NaN to empty strings (for non-date columns)
            for col in df[env].columns:
                if col not in ['CREATED_DATE', 'LAST_ALTERED_DATE']:
                    df[env][col] = df[env][col].fillna('')
        for table_data, table_name in [(dft[env], 'OBJECTS_TRACKING'), (dfdt[env], 'OBJECTS_TRACKING'), (dfv[env], 'OBJECTS_TRACKING'), (df_cross[env], 'CROSS_LINEAGE_ENVIRONMENT_OBJECTS')]:
            if len(table_data) > 0:
                try:
                    execute_snowflake_query(data=table_data, table_name=table_name, key_columns=[
                                            'OBJECT_CATALOG', 'SCHEMA', 'OBJECT_NAME', 'UPSTREAM_LINEAGE'])
                    logging.info("Rows are inserted")
                except Exception as e:
                    logging.error(f"Error inserting data: {e}")

    smtp_body += "</body></html>"
    ssm_client = aws_utility.create_client('ssm')
    recipient_emails = aws_utility.get_param_value(ssm_client, '/apps/airflow/objects-tracking')
    recipient_emails = recipient_emails.split(",")
    try:
        for recipient_email in recipient_emails:
            try:
                # Send email to each recipient
                obj = _get_smtp_obj()
                smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
                msg = MIMEMultipart('alternative')
                msg['From'] = smtp_from
                mime_body = MIMEText(smtp_body, 'html')
                # Attach MIME body to the email message
                msg.attach(mime_body)
                msg['To'] = recipient_email
                msg['Subject'] = f"Daily Objects Report - {yest}"
                obj.sendmail(to_addrs=recipient_email,
                             from_addr=smtp_from, msg=msg.as_string())
                obj.quit()
            except smtplib.SMTPRecipientsRefused:
                continue
    except Exception as e:
        logging.error("An error occurred:", e)


# Define the PythonOperator to trigger the email sending task
send_email_task = PythonOperator(
    task_id='send_email_with_tables',
    python_callable=send_email,
    dag=dag
)

# Set task dependencies
send_email_task
