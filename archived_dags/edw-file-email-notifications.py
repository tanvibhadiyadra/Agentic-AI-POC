from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime
from custom.common.email_alert import email_alert
from airflow.configuration import conf
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
from custom.common.snowflake_audit import snowflake_audit
import logging
from airflow.models import Variable
from custom.common.aws_utility import aws_utility
from custom.common.snowflake_utility import SnowflakeCursor
import pendulum

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 9, 27, tz="America/Chicago"),
    'provide_context': True,
    'retries': 0
}


dag = DAG(
    'edw-file-email-notifications',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    concurrency=3,
    schedule_interval='0 8 * * *',
    on_failure_callback=email_alert
)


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


def snowflake_conn():
    env = Variable.get("env")
    ssm_client = aws_utility.create_client('ssm')
    ssm_params = aws_utility.get_ssm_params_by_path(ssm_client, '/users/snowflake/')
    logging.info(env)
    warehouse = ''

    snf_params = {
        'dev': {'database': 'DEV_TZ'},
        'qa': {'database': 'QA_TZ'},
        'prod': {'database': 'PROD_TZ'}
    }

    if env.upper() in ["DEV", "QA"]:
        warehouse = 'SVC_EDW_XS_WAREHOUSE'
    elif env.upper() == "PROD":
        warehouse = 'SVC_EDW_PROD_XS_WAREHOUSE'

    role = f"SVC_{env.upper()}_ETL_ROLE"

    snf_params[env.lower()].update({
        'user': ssm_params.get('/users/snowflake/account/user'),
        'account': ssm_params.get('/users/snowflake/account'),
        'schema': 'EDW_STAGING',
        'warehouse': warehouse,
        'role': role,
        'env': env
    })

    snowflake_config = {
        'dev': {'database': 'DEV_TZ'},
        'qa': {'database': 'QA_TZ'},
        'prod': {'database': 'PROD_TZ'}
    }[env.lower()]

    params = {'snowflake_user': ssm_params.get('/users/snowflake/account/user'),
              'account': ssm_params.get('/users/snowflake/account'),
              'warehouse': warehouse,
              'database': snowflake_config['database'],
              'schema': 'EDW_STAGING',
              'snowflake_role': role
              }

    # Creating a Snowflake connection and opening a cursor
    snowflake_conn = SnowflakeCursor(params)
    return snowflake_conn, snf_params


def newcoentity():
    try:
        env = Variable.get("env")
        cur, snf_params = snowflake_conn()
        s = snowflake_audit()
        s.start_audit(cur, 'SP_NEWCOENTITIES', 'edw_staging', dag.dag_id, 'newcoentity')
        cur.execute("select count(*) from {database}.EDW.DimProductType1 where IsEntity = 1 AND cast(w_insertdatetime as date) = current_date ".format(**snf_params[env.lower()]))
        op1 = cur.fetchone()[0]
        cur.close()
        if op1 > 0:
            cur, snf_params = snowflake_conn()
            sp_call = "Call {database}.{schema}.SP_NEWCOENTITIES();".format(**snf_params[env.lower()])
            cur.execute(sp_call)
            cur.close()

            bucket = Variable.get('edw_s3_bucket')
            key = Variable.get('edw_file_email_notifications_newcoentities') + 'NewCoEntities.txt'
            # Create a new key for the renamed file
            fn1 = Variable.get('edw_file_email_notifications_newcoentities') + 'NewCoEntities ('
            fn2 = datetime.now().strftime('%Y-%m-%d') + ').txt'
            newfilename = fn1 + fn2

            s3_client = aws_utility.create_client('s3')

            # Copying the original file to a newfile name
            copy_source = {'Bucket': bucket, 'Key': key}
            s3_client.copy_object(CopySource=copy_source, Bucket=bucket,
                                  Key=newfilename)
            logging.info('Copied the original file to a new file and name...')

            # Deleting the orignal file
            s3_client.delete_object(Bucket=bucket, Key=key)
            logging.info('Deleted the original file...')

            # Send email to Business
            obj = _get_smtp_obj()
            smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
            ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
            environment = env.upper()
            dtnowsec = datetime.now().strftime('%Y-%m-%d %H.%M.%S')
            msg = MIMEMultipart()
            smtp_body = """\
            <html>
            <head></head>
            <body>
            <p>The attached file contains a list of new NewCo entity \
                 properties that were added to the EDW Product dimension.</p>
            <br>
            </body>
            </html>
            """
            msg['Subject'] = f"New NewCo Entities Added {environment}"
            msg['From'] = smtp_from
            mime_body = MIMEText(smtp_body, 'html')
            msg.attach(mime_body)
            file_object = s3_client.get_object(
                Bucket=bucket,
                Key=newfilename)
            file_content = file_object['Body'].read()
            msg.attach(MIMEApplication(
                file_content,
                Name='NewNewCoEntities (' + dtnowsec + ').txt'))
            # send mail and close smtplib object connection
            obj.sendmail(to_addrs=ALERT_TO,
                         from_addr=smtp_from, msg=msg.as_string())
            obj.quit()
        else:
            logging.info('No New NewCoEntities data for today')

    except Exception as e:
        logging.info(e)
        raise e


def propertyownedsnapshotdaydiffs():
    try:
        env = Variable.get("env")
        cur, snf_params = snowflake_conn()
        s = snowflake_audit()
        s.start_audit(cur, 'propertyownedsnapshotdaydiffs', 'edw_staging', dag.dag_id, 'propertyownedsnapshotdaydiffs')
        cur.execute("""
            WITH PropertyAcquisitionDaysCte AS (
                SELECT
                    DISTINCT PropertySPK,
                    UnitSPK,
                    YardiPropertyCode,
                    DATEDIFF(DAY, IFF(AcquisitionDate < '1/1/2016','1/1/2016',AcquisitionDate),
                    IFF(DispositionDate IS NULL, DATEADD(DAY, 1, current_date), DispositionDate)) AS AcquisitionDays
                    FROM {database}.EDW.vwDimProduct
                WHERE AcquisitionDate IS NOT NULL
                    AND IFNULL(DispositionDate, CURRENT_DATE) > '12/31/2015'
                    AND AcquisitionStatusCurrent NOT IN ('Cancelled', 'Cancelled/ Never Purchased','Diligence','Inactive','Unwound','Duplicate')
                    AND UnitSPK NOT IN (48715, 48714, 5521900000, 1586700000, 0)
                    AND UnitSPK NOT IN (SELECT UnitSPK FROM {database}.EDW.DimProductType1 WHERE UnitStatus='Excluded')
            ),
             PropertySnapshotDayCountCte AS (
                SELECT
                    p.PropertySPK,
                    p.UnitSPK,
                    COUNT(*) AS SnapshotCount
                    FROM {database}.EDW.FactDailyHomeStatusSnapshot f
                    INNER JOIN {database}.EDW.DimProductType2 p ON p.DimProductPropertyWID=f.DimProductPropertyWID
                WHERE f.DateKey >= 20160101
                    AND UnitSPK NOT IN (48715, 48714, 5521900000, 1586700000)
                GROUP BY p.PropertySPK, p.UnitSPK
            )
            SELECT count(*)
            FROM PropertyAcquisitionDaysCte c1
            LEFT JOIN PropertySnapshotDayCountCte c2 ON c2.PropertySPK = c1.PropertySPK AND c2.UnitSPK = c1.UnitSPK
            WHERE c1.AcquisitionDays <> IFNULL(c2.SnapshotCount, 0)
            ORDER BY c1.YardiPropertyCode
            """.format(**snf_params[env.lower()]))
        op1 = cur.fetchone()[0]
        cur.close()
        if op1 > 0:
            cur, snf_params = snowflake_conn()
            sp_call = "Call {database}.{schema}.SP_PROPERTYOWNEDSNAPSHOTDAYDIFFS();".format(**snf_params[env.lower()])
            cur.execute(sp_call)
            cur.close()

            bucket = Variable.get('edw_s3_bucket')
            fn1 = Variable.get('edw_file_email_notifications_adhoc_key') + "/propertyownedsnapshotdaysiffs/"
            key = fn1 + 'PropertyOwnedSnapshotDayDiffs.txt'

            # Create a new key for the renamed file
            fn2 = datetime.now().strftime('%Y-%m-%d') + ').txt'
            newfilename = fn1 + 'PropertyOwnedSnapshotDayDiffs (' + fn2

            s3_client = aws_utility.create_client('s3')

            # Copying the original file to a newfile name
            copy_source = {'Bucket': bucket, 'Key': key}
            s3_client.copy_object(CopySource=copy_source, Bucket=bucket,
                                  Key=newfilename)
            logging.info('Copied the original file to a new file and name...')

            # Deleting the orignal file
            s3_client.delete_object(Bucket=bucket, Key=key)
            logging.info('Deleted the original file...')

            # Send email to Business
            obj = _get_smtp_obj()
            smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
            ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
            dtnowsec = datetime.now().strftime('%Y-%m-%d %H.%M.%S')
            environment = env.upper()
            msg = MIMEMultipart()
            smtp_body = """\
            <html>
            <head></head>
            <body>
            <p>The attached file contains a list of properties that have a \
                discrepancy between the days a property has been owned \
                (acquisition to disposition) and the number of snapshots \
                recorded in FactDailyHomeStatusSnapshot.</p>
            <br>
            </body>
            </html>
            """
            msg['Subject'] = f"""Property Owned Versus Snapshot Day Diffs
             {environment}"""
            msg['From'] = smtp_from
            mime_body = MIMEText(smtp_body, 'html')
            msg.attach(mime_body)
            file_object = s3_client.get_object(
                Bucket=bucket,
                Key=newfilename)
            file_content = file_object['Body'].read()
            msg.attach(MIMEApplication(
                file_content,
                Name='PropertyOwnedSnapshotDayDiffs (' + dtnowsec + ').txt'))
            # send mail and close smtplib object connection
            obj.sendmail(to_addrs=ALERT_TO,
                         from_addr=smtp_from, msg=msg.as_string())
            obj.quit()
        else:
            logging.info('No list of properties having discrepancies data for today')

    except Exception as e:
        logging.info(e)
        raise e


def missinghouseholdevents():
    try:
        env = Variable.get("env")
        cur, snf_params = snowflake_conn()
        s = snowflake_audit()
        s.start_audit(cur, 'missinghouseholdevents', 'edw_staging', dag.dag_id, 'missinghouseholdevents')
        cur.execute("""
            WITH newcoyardi_tenant_history AS (
                SELECT
                    UPPER(RTRIM(CAST(CASE WHEN th.sevent = '' THEN 'Unknown' ELSE th.sevent END AS VARCHAR(75)))) AS householdevent,
                    th.hmy AS householdeventspk,
                    CAST(th.htent AS BIGINT) AS householdspk,
                    CAST(t.hunit AS BIGINT) AS unitspk,
                    CAST(t.hproperty AS VARCHAR(30)) AS propertyspk,
                    CAST(th.dtdate AS DATETIME) AS date,
                    TO_CHAR(th.dtdate, 'YYYYMMDD')::INT AS datekey,
                    UPPER(RTRIM(pa.market)) AS market,
                    CAST('Tenant History' AS VARCHAR(25)) AS newcoyardisource,
                    th.dtoccurred AS dateoccurred
                FROM {env}_rz.yardi_dbo.edwtenanthistory th
                INNER JOIN {env}_rz.yardi_dbo.tenant t ON th.htent = t.hmyperson
                INNER JOIN {env}_rz.yardi_dbo.propattributes pa ON t.hproperty = pa.hmy
                WHERE t.hunit IS NOT NULL
                    AND th.dtdate >= DATEADD(MONTH, -6, CAST(CONVERT_TIMEZONE('America/Los_Angeles', 'America/Chicago', GETDATE()) AS DATETIME))
                    AND IFNULL(UPPER(RTRIM(pa.Market)), '') != 'TEST'
            ),
            newcoyardi_prospect_history AS (
                SELECT
                    UPPER(RTRIM(CAST(CASE WHEN ph.stype = '' THEN 'Unknown' ELSE stype END AS VARCHAR(75)))) AS householdevent,
                    ph.hmy AS householdeventspk,
                    CAST(ph.hprospect AS BIGINT) AS householdspk,
                    CAST(p.hmy AS VARCHAR(30)) AS propertyspk,
                    CAST(u.hmy AS BIGINT) AS unitspk,
                    CAST(ph.dtdate AS DATETIME) AS date,
                    TO_CHAR(CAST(ph.dtdate AS DATETIME), 'YYYYMMDD')::INT AS datekey,
                    UPPER(RTRIM(pa.market)) AS market,
                    CAST('Prospect History' AS VARCHAR(25)) AS newcoyardisource,
                    CAST(NULL AS DATETIME) AS dateoccurred
                FROM {env}_rz.yardi_dbo.prospect_history ph
                INNER JOIN {env}_rz.yardi_dbo.property p ON ph.hproperty = p.hmy
                INNER JOIN {env}_rz.yardi_dbo.unit u ON u.hproperty = p.hmy AND u.hmy = ph.hunit
                INNER JOIN {env}_rz.yardi_dbo.propattributes pa ON pa.hmy = p.hmy
                WHERE CAST(ph.dtdate AS DATETIME) >= DATEADD(MONTH, -6, CAST(CONVERT_TIMEZONE('America/Los_Angeles', 'America/Chicago', GETDATE()) AS DATETIME))
                    AND ph.hprospect <> 0
                    AND IFNULL(UPPER(RTRIM(pa.Market)), '') <> 'TEST'
            ),
            unionall_newco AS (
                SELECT
                    householdevent,
                    householdeventspk,
                    householdspk,
                    unitspk,
                    propertyspk,
                    date,
                    datekey,
                    market,
                    newcoyardisource,
                    dateoccurred
                FROM newcoyardi_tenant_history
                UNION
                SELECT
                    householdevent,
                    householdeventspk,
                    householdspk,
                    unitspk,
                    propertyspk,
                    date,
                    datekey,
                    market,
                    newcoyardisource,
                    dateoccurred
                FROM newcoyardi_prospect_history
            ),
            dpt2 AS (
                SELECT
                    dimproductpropertywid,
                    propertyspk,
                    unitspk,
                    rowstartdate,
                    rowenddate
                FROM {database}.edw.dimproducttype2
            ),
            dptwid AS (
                SELECT
                    unionall_newco.*,
                    dpt2.dimproductpropertywid
                FROM unionall_newco
                INNER JOIN dpt2 ON unionall_newco.propertyspk = dpt2.propertyspk
                AND unionall_newco.unitspk = dpt2.unitspk AND unionall_newco.datekey
                BETWEEN TRY_CAST(TO_VARCHAR(dpt2.rowstartdate, 'YYYYMMDD') AS INTEGER)
                AND TRY_CAST(TO_VARCHAR(dpt2.rowenddate, 'YYYYMMDD') AS INTEGER)
            ),
            dhht2 AS (
                SELECT
                    dimhouseholdwid,
                    householdspk,
                    rowstartdate,
                    rowenddate
                FROM {database}.edw.DIMHOUSEHOLDTYPE2
            ),
            dhhwid AS (
                SELECT
                    dptwid.*,
                    dhht2.dimhouseholdwid
                FROM dptwid
                INNER JOIN dhht2 ON dptwid.householdspk = dhht2.householdspk
                AND dptwid.datekey BETWEEN TO_VARCHAR(dhht2.rowstartdate, 'YYYYMMDD')::INT AND
                TO_VARCHAR(dhht2.rowenddate, 'YYYYMMDD')::INT
            ),

            dimhousehold_event AS (
                SELECT
                    dimhouseholdeventwid,
                    UPPER(RTRIM(householdevent)) AS householdevent,
                    rowsourcesystem
                FROM {database}.edw.dimhouseholdevent
            )
            SELECT COUNT(*) FROM dhhwid where householdevent not in (select householdevent from dimhousehold_event);
            """.format(**snf_params[env.lower()]))

        op1 = cur.fetchone()[0]
        cur.close()
        if op1 > 0:
            cursor, snf_params = snowflake_conn()
            sp_call = "Call {database}.{schema}.SP_MISSINGHOUSEHOLDEVENTS();".format(**snf_params[env.lower()])

            cursor.execute(sp_call)
            cursor.close()

            fn1 = Variable.get('edw_file_email_notifications_adhoc_key') + "/missinghouseholdevents/"
            bucket = Variable.get('edw_s3_bucket')
            key = fn1 + 'missinghouseholdevents.txt'

            # Create a new key for the renamed file
            fn2 = datetime.now().strftime('%Y-%m-%d') + ').txt'
            newfilename = fn1 + 'missinghouseholdevents (' + fn2

            s3_client = aws_utility.create_client('s3')

            # Copying the original file to a newfile name
            copy_source = {'Bucket': bucket, 'Key': key}
            s3_client.copy_object(CopySource=copy_source, Bucket=bucket,
                                  Key=newfilename)
            logging.info('Copied the original file to a new file and name...')

            # Deleting the orignal file
            s3_client.delete_object(Bucket=bucket, Key=key)
            logging.info('Deleted the original file...')
            # Send email to Business
            obj = _get_smtp_obj()
            smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
            ALERT_TO = Variable.get('EDW_ALERT_EMAIL')
            environment = env.upper()
            dtnowsec = datetime.now().strftime('%Y-%m-%d %H.%M.%S')
            msg = MIMEMultipart()
            smtp_body = """\
            <html>
            <head></head>
            <body>
            <p>The attached file contains a list of household events where \
               the associated event in DimHouseholdEvent does not yet exist. \
               Typically, these events are "APPLICANT TRANSFER (TO <Yardi \
               Property Code>)" and we don't currently include these events \
               in the cube.  These events will be added to the relational \
               fact table on the subsequent EDW Daily ETL job run. \
               Please review the attached file to ensure that only \
               "APPLICANT TRANSFER (TO <Yardi Property Code>)" events exist \
               and in very small numbers.</p>
            <br>
            </body>
            </html>
            """
            msg['Subject'] = f"Missing House Hold Events {environment}"
            msg['From'] = smtp_from
            mime_body = MIMEText(smtp_body, 'html')
            msg.attach(mime_body)
            file_object = s3_client.get_object(
                Bucket=bucket,
                Key=newfilename)
            file_content = file_object['Body'].read()
            msg.attach(MIMEApplication(
                file_content,
                Name='MissingHouseHoldEvents (' + dtnowsec + ').txt'))
            # send mail and close smtplib object connection
            obj.sendmail(to_addrs=ALERT_TO,
                         from_addr=smtp_from, msg=msg.as_string())
            obj.quit()
        else:
            logging.info('No Missing HouseHold Events for today')

    except Exception as e:
        logging.info(e)
        raise e


newcoentity = PythonOperator(
    task_id='newcoentity',
    python_callable=newcoentity,
    provide_context=True,
    dag=dag,
    on_failure_callback=email_alert
)

propertyownedsnapshotdaydiffs = PythonOperator(
    task_id='propertyownedsnapshotdaydiffs',
    python_callable=propertyownedsnapshotdaydiffs,
    provide_context=True,
    dag=dag,
    on_failure_callback=email_alert
)

missinghouseholdevents = PythonOperator(
    task_id='missinghouseholdevents',
    python_callable=missinghouseholdevents,
    provide_context=True,
    dag=dag,
    on_failure_callback=email_alert
)

# execution flow
newcoentity >> propertyownedsnapshotdaydiffs >> missinghouseholdevents
