import logging
import smtplib
from datetime import date, datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.application import MIMEApplication
import boto3
from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python_operator import PythonOperator
from custom.common.email_alert import email_alert
from pandas import DataFrame
from io import StringIO
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from airflow.models import Variable

default_args = {
    "owner": "data-and-analytics",
    "start_date": datetime(2022, 1, 1),
    "provide_context": True,
    "retries": 0,
    "timezone": "US/Central"
}

dag = DAG(
    "Pathway_extract_Automation",
    default_args=default_args,
    catchup=False,
    schedule_interval="0 13 * * *",
    on_failure_callback=email_alert
)


# get the snowflake authentication information
def get_snowflake_info():
    logging.info("Getting env info")
    session = boto3.session.Session()
    ssm_client = session.client("ssm", region_name="us-east-1")
    env_value = Variable.get("env")

    snf_acc_param = ssm_client.get_parameter(
        Name="/users/snowflake/account", WithDecryption=True
    )
    snf_acc_value = snf_acc_param.get("Parameter").get("Value")

    snf_user_param = ssm_client.get_parameter(
        Name="/users/snowflake/account/user", WithDecryption=True
    )
    snf_user_value = snf_user_param.get("Parameter").get("Value")

    snf_key_param = ssm_client.get_parameter(
        Name="/users/snowflake/account/password", WithDecryption=True
    )
    snf_key_value = snf_key_param.get("Parameter").get("Value")
    env_var = {
        "env": env_value,
        "snf_account": snf_acc_value,
        "snf_user": snf_user_value,
        "snf_key": snf_key_value,
    }
    env_var["schema"] = "SMS_ASSIST"
    env_var["role"] = f"svc_{env_value}_etl_role"

    if env_value == "qa":
        env_var["database"] = "QA_RZ"
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'
    elif env_value == "prod":
        env_var["database"] = "PROD_RZ"
        env_var['warehouse'] = 'SVC_PROD_ETL_S_WAREHOUSE'
    else:
        env_var["database"] = "DEV_RZ"
        env_var['warehouse'] = 'SVC_ETL_S_WAREHOUSE'

    return env_var


# get smtplib object using airflow config details
def get_smtp_obj():
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def send_email(audit_data, success_flag):

    # today's date
    today = datetime.now().strftime("%m-%d-%Y")
    date1 = date.today()
    filename = "Pathway WO Export - " + date1.strftime("%m_%d_%Y") + ".csv"

    obj = get_smtp_obj()
    ALERT_TO = []
    auxiliaryList = Variable.get("email_recipients", deserialize_json=True)
    for key in auxiliaryList.keys():
        ALERT_TO.append(auxiliaryList[key])

    # ALERT_TO = [
    #    "pranv.nair@invitationhomes.com",
    #    "Pathway@invitationhomes.com",
    #    "hemchand.kochukuttan@invitationhomes.com",
    #    "ih.reports@yourpathway.com",
    #    "roberto.ross@invitationhomes.com"]
    # get_ssm_value('/apps/airflow/alert_recipient')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

    # env_val = value.upper()
    # env_val = sf_secret["env_var"]
    # create MIME object
    msg = MIMEMultipart()

    smtp_body = """
        <html>
    <head></head>
    <body>
    <p>Hi Team,</p>
    <p>Please find the spreadsheet attached for Pathway WO Export above with
    the details loaded in today's run.</p>
    </body>
    </html>
    """.format()
    if success_flag == 1:
        msg['Subject'] = f"Pathway WO Export - {today}"
    elif success_flag == 0:
        msg['Subject'] = f"Alert: Pathway WO Export - {today}"
        msg['X-Priority'] = '2'

    msg['From'] = smtp_from
    mime_body = MIMEText(smtp_body, 'html')
    msg.attach(mime_body)
    textStream = StringIO()
    audit_data.to_csv(textStream, index=False)
    msg.attach(MIMEApplication(textStream.getvalue(), Name=filename))

    # send mail and close smtplib object connection
    obj.sendmail(to_addrs=ALERT_TO, from_addr=smtp_from, msg=msg.as_string())
    obj.quit()


def get_data():
    env_var = get_snowflake_info()
    params = {
        "snowflake_user": env_var["snf_user"],
        "password": env_var["snf_key"],
        "account": env_var["snf_account"],
        "warehouse": env_var["warehouse"],
        "database": env_var["database"],
        "schema": env_var["schema"],
        "snowflake_role": env_var["role"]
    }
    value = env_var["env"]
    s = snowflake_audit()
    try:

        task_id = "Pathway_extract"
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(
            snowflake_cur, "SMS_ASSIST", params["schema"],
            dag.dag_id, task_id
        )

        snowflake_cur.execute('''SELECT
        r.wonum,
        DATE(CONVERT_TIMEZONE('UTC','America/Chicago',r.calldate))
        as "CALLDATE",
        DATE(CONVERT_TIMEZONE('UTC','America/Chicago',r.completedate))
        as "COMPLETEDATE",
        r.servicecategoryname,
        r.servicetypename,
        r.servicecodename,
        r.locationnumber,
        r.address,
        r.city,
        r.state,
        r.zipcode,
        r.region,
        r.chargeback,
        r.customerstatusname,
        concat('"',r.additionaldetail,'"') as "ADDITIONALDETAIL",
        concat('"',r.invoicetext,'"') as "INVOICETEXT",
        concat('"',r.performancedescription,'"') as "PERFORMANCEDESCRIPTION",
        r.invoicetotaldirect,
        r.priorityabbrname
        FROM {}_RZ."SMS_ASSIST"."WO_WOREACTIVE" AS r
        WHERE UPPER(LEFT(r.locationnumber, 2)) = 'PW'
        AND r.statusname != 'Cancelled'
        ORDER BY r.calldate;'''.format(value.upper()))

        # snowflake_cur.execute(sql)
        res = snowflake_cur.fetchall()

    # columns =[i[0] for i in snowflake_cur.description]
        # audit_data = DataFrame(snowflake_cur.fetchall(), columns=[
        # i[0] for i in snowflake_cur.description])
        audit_data = DataFrame(res, columns=[
            "WONUM", "CALLDATE", "COMPLETEDATE", "SERVICECATEGORYNAME",
            "SERVICETYPENAME", "SERVICECODENAME", "LOCATIONNUMBER",
            "ADDRESS", "CITY", "STATE", "ZIPCODE", "REGION",
            "CHARGEBACK", "CUSTOMERSTATUSNAME", "ADDITIONALDETAIL",
            "INVOICETEXT", "PERFORMANCEDESCRIPTION", "INVOICETOTALDIRECT",
            "PRIORITYABBRNAME"])
        # success_flag = np.where((df1['Total'][0] == df1['Success'][0]), 1, 0)
        success_flag = 1
        if (audit_data.size != 0):
            logging.info(res)
            s.end_success_audit(res)
            snowflake_cur.close()
            send_email(audit_data,
                       success_flag)
        else:
            logging.info("No Audit Data Available.")

    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


audit_email = PythonOperator(
    task_id='daily_audit_pathway_extract_email',
    python_callable=get_data,
    provide_context=True,
    dag=dag
)

audit_email
