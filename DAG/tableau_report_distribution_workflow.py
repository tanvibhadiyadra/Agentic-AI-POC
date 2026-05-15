import json
import logging
import xml.etree.ElementTree as ET
from datetime import datetime
from io import BytesIO
from typing import List, Optional, Tuple
# from custom.common.snowflake_audit import snowflake_audit
import boto3
import pandas as pd
import requests
from airflow import DAG
from airflow.configuration import conf
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import smtplib

# Import common utilities
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.utils.trigger_rule import TriggerRule
from custom.common.email_alert import email_alert


# ---- Load config from Airflow Variable ----
def load_config():
    """
    Load configuration from Airflow Variable.
    The config is stored as raw JSON text in Variable: tableau_report_distribution_config
    """
    config_json = Variable.get("tableau_report_distribution_config")
    config = json.loads(config_json)

    logging.info("Loaded config from Airflow Variable: tableau_report_distribution_config")
    return config


def _get_boto_client(service_name):
    """
    Get boto3 client for required AWS service.

    Args:
        service_name: Name of the AWS service (e.g., 's3', 'ssm')

    Returns:
        boto3 client for the specified service
    """
    client = boto3.client(service_name, region_name='us-east-1')
    return client


def _get_ssm_value(name):
    """
    Get decrypted value from AWS Systems Manager Parameter Store.

    Args:
        name: Parameter name/path in SSM

    Returns:
        Decrypted parameter value
    """
    client = _get_boto_client('ssm')
    resource = client.get_parameter(Name=name, WithDecryption=True)
    value = resource['Parameter']['Value']
    return value


def tableau_authenticate(tableau_base_url: str, personal_access_token_name: str,
                         personal_access_token_secret: str, site_content_url: str = "") -> Tuple[str, str]:
    """
    Authenticate with Tableau API using personal access token.

    Returns:
        Tuple of (token, site_id)
    """
    auth_url = f"{tableau_base_url}/api/3.19/auth/signin"

    site_xml = (
        f'<site contentUrl="{site_content_url}" />'
        if site_content_url
        else '<site contentUrl="" />'
    )

    xml_body = f"""<tsRequest>
        <credentials personalAccessTokenName="{personal_access_token_name}"
                     personalAccessTokenSecret="{personal_access_token_secret}">
            {site_xml}
        </credentials>
    </tsRequest>"""

    response = requests.post(auth_url, data=xml_body)
    response.raise_for_status()

    # Parse XML response (NAMESPACE-AWARE)
    root = ET.fromstring(response.content)

    # Tableau REST API namespace
    ns = {"t": "http://tableau.com/api"}

    credentials = root.find(".//t:credentials", ns)
    if credentials is None:
        raise ValueError("No credentials found in Tableau authentication response")

    token = credentials.get("token")
    if not token:
        raise ValueError("No token found in Tableau authentication response")

    # Extract site information
    site = credentials.find(".//t:site", ns)
    if site is None:
        raise ValueError("No site found in Tableau authentication response")

    site_id = site.get("id")
    if not site_id:
        raise ValueError("No site ID found in Tableau authentication response")

    return token, site_id


def get_tableau_revision_history(tableau_base_url: str, token: str, site_id: str,
                                 workbook_id: str) -> int:
    """
    Get the latest revision number for a Tableau workbook.

    Args:
        tableau_base_url: Base URL for Tableau server
        token: Tableau authentication token
        site_id: Tableau site ID
        workbook_id: Workbook ID

    Returns:
        Latest revision number (integer)
    """
    try:
        url = f"{tableau_base_url}/api/3.19/sites/{site_id}/workbooks/{workbook_id}/revisions"
        headers = {"X-Tableau-Auth": token, "Accept": "application/xml"}

        response = requests.get(url, headers=headers)
        response.raise_for_status()

        # Parse XML response (namespace-aware)
        root = ET.fromstring(response.content)
        ns = {"t": "http://tableau.com/api"}
        revisions = root.findall('.//t:revision', ns)

        if not revisions:
            logging.warning("No revisions found for workbook")
            return 0

        # Find the current revision (marked with current="true") or the first one
        latest_revision = None
        for revision in revisions:
            if revision.get('current') == 'true':
                latest_revision = revision
                break

        if latest_revision is None:
            # If no current revision marked, get the first one (should be latest)
            latest_revision = revisions[0]

        revision_number = int(latest_revision.get('revisionNumber'))
        logging.info(f"Latest revision number for workbook: {revision_number}")

        return revision_number
    except Exception as e:
        logging.error(f"Error getting revision history: {str(e)}")
        raise


def validate_revision_number(config_revision: int, tableau_revision: int) -> bool:
    """
    Validate that the config revision number matches the Tableau revision number.

    Args:
        config_revision: Revision number from config file
        tableau_revision: Latest revision number from Tableau

    Returns:
        True if revision numbers match, False otherwise
    """
    if config_revision == tableau_revision:
        return True
    else:
        return False


def get_smtp_obj():
    """
    Get SMTP object using Airflow configuration details.
    Follows the pattern from snowflake_usage_cost.py

    Returns:
        SMTP object ready to send emails
    """
    smtp_host = conf.get('smtp', 'SMTP_HOST')
    smtp_port = conf.getint('smtp', 'SMTP_PORT')
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
    smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
    smtp_obj.starttls()
    smtp_obj.login(smtp_from, smtp_pwd)
    return smtp_obj


def send_revision_mismatch_email(config_revision: int, tableau_revision: int,
                                 workbook_name: str, recipients: List[str]):
    """
    Send email notification when revision number doesn't match.
    Follows the pattern from snowflake_usage_cost.py

    Args:
        config_revision: Revision number from config file
        tableau_revision: Latest revision number from Tableau
        workbook_name: Name of the workbook
        recipients: List of email recipients
    """
    try:
        smtp_obj = get_smtp_obj()
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')

        msg = MIMEMultipart()
        msg['Subject'] = f"Alert: Revision Number Mismatch for {workbook_name}"
        msg['From'] = smtp_from
        msg['To'] = ", ".join(recipients)
        msg['X-Priority'] = '2'  # High priority

        body = f"""
        <html>
        <head></head>
        <body>
        <p>Hello Team,</p>
        <p>The revision number validation has failed for workbook: <strong>{workbook_name}</strong></p>
        <p><strong>Config Revision Number:</strong> {config_revision}</p>
        <p><strong>Tableau Latest Revision Number:</strong> {tableau_revision}</p>
        <p>Please review the new revision and update the config file if needed.</p>
        <p>Thank you,
Automated Reporting System</p>
        </body>
        </html>
        """

        mime_body = MIMEText(body, 'html')
        msg.attach(mime_body)

        smtp_obj.sendmail(to_addrs=recipients, from_addr=smtp_from, msg=msg.as_string())
        smtp_obj.quit()

    except Exception:
        raise


def validate_revision_task(current_revision_number, workbook_id, workbook_name):
    """
    Task to validate revision number against Tableau.
    If validation fails, sends email and raises exception to stop workflow.
    """
    try:
        tableau_base_url = Variable.get("tableau_base_url")
        tableau_site_content_url = Variable.get("tableau_site_content_url", default_var="")
        pat_name = _get_ssm_value('/apps/tableau/broker_email_token_name')
        pat_secret = _get_ssm_value('/apps/tableau/broker_email_token_secret')

        token, tableau_site_id = tableau_authenticate(tableau_base_url, pat_name, pat_secret, tableau_site_content_url)

        tableau_revision = get_tableau_revision_history(
            tableau_base_url, token, tableau_site_id, workbook_id
        )

        if not validate_revision_number(current_revision_number, tableau_revision):
            # Get recipients list from Airflow Variable (JSON array format)
            recipients_json = Variable.get("tableau_report_revision_alert_recipients", default_var='["ed-core@invitationhomes.com"]')
            recipients_list = json.loads(recipients_json)

            send_revision_mismatch_email(
                current_revision_number, tableau_revision, workbook_name, recipients_list
            )

            # Raise exception to stop workflow
            raise ValueError(
                f"Revision validation failed. Config revision: {current_revision_number}, "
                f"Tableau revision: {tableau_revision}. Email sent to notify team."
            )

        return True
    except Exception:
        raise


def download_excel_from_sharepoint(file_path: str) -> pd.DataFrame:
    """
    Download Excel file from SharePoint and return the first (and typically only) sheet as a DataFrame.
    Each workflow now has its own Excel file.

    Args:
        sharepoint_drive_id: SharePoint drive ID
        file_path: Path to the Excel file in SharePoint (e.g., "folder/file.xlsx")

    Returns:
        pandas DataFrame containing the Excel data
    """

    try:
        # Get SharePoint credentials from SSM
        client_id = _get_ssm_value('/apps/microsoft/broker_automation/client_id')
        client_secret = _get_ssm_value('/apps/microsoft/broker_automation/client_secret')
        tenant_id = _get_ssm_value('/apps/microsoft/broker_automation/tenant_id')
        sharepoint_site_id = _get_ssm_value('/apps/microsoft/broker_automation/img_site_id')
        sharepoint_drive_id = _get_ssm_value('/apps/microsoft/broker_automation/img_drive_id')
        # Authenticate with Microsoft Graph API
        auth_url = f'https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token'
        data = {
            'grant_type': 'client_credentials',
            'client_id': client_id,
            'client_secret': client_secret,
            'scope': 'https://graph.microsoft.com/.default'
        }

        auth_response = requests.post(auth_url, data=data)
        auth_response.raise_for_status()
        access_token = auth_response.json()['access_token']

        # Download file from SharePoint
        file_url = f'https://graph.microsoft.com/v1.0/sites/{sharepoint_site_id}/drives/{sharepoint_drive_id}/items/root:/{file_path}:/content'
        headers = {
            'Authorization': f'Bearer {access_token}',
            'Accept': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        }

        file_response = requests.get(file_url, headers=headers)
        file_response.raise_for_status()

        # Read Excel file - read first sheet (each workflow has its own Excel file)
        excel_data = BytesIO(file_response.content)

        # Read first sheet
        excel_file = pd.ExcelFile(excel_data)

        df = pd.read_excel(excel_file)
        print("excel data:", df)
        return df
    except Exception as e:
        print("error downloading excel file from sharepoint:", e)
        raise


def upload_bytes_to_s3(
    bucket: str,
    key: str,
    content: bytes,
    content_type: str
) -> str:
    """
    Upload in-memory bytes to S3 and return the S3 URI.

    Args:
        bucket: S3 bucket name
        key: S3 object key (path inside bucket)
        content: File content as bytes
        content_type: MIME type (e.g. application/pdf)

    Returns:
        S3 URI (s3://bucket/key)
    """
    s3 = boto3.client("s3")

    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=content,
        ContentType=content_type
    )

    return f"s3://{bucket}/{key}"


def _normalize_tableau_page_name_for_s3(name: str) -> str:
    """Normalize tableau page name for S3 path (e.g. 'Score By Market' -> 'Score_By_Market')."""
    return str(name).replace(" ", "_").strip() or "unknown"


def store_excel_to_s3(
    tableau_output_path: str,
    automation_name: str,
    df: pd.DataFrame,
    tableau_page_name: Optional[str] = None,
) -> str:
    """
    Store processed Excel in S3 under automation_name + run_date partition.
    If tableau_page_name is provided, path includes tableau_page_name=... (same structure as PDFs).
    """
    run_date = datetime.utcnow().strftime("%Y-%m-%d")

    bucket, prefix = tableau_output_path.replace("s3://", "").split("/", 1)
    prefix = prefix.rstrip("/")  # avoid double slash

    if tableau_page_name:
        page_part = _normalize_tableau_page_name_for_s3(tableau_page_name)
        key = (
            f"{prefix}/"
            f"automation_name={automation_name}/"
            f"tableau_page_name={page_part}/"
            f"excel_archive/"
            f"run_date={run_date}/"
            f"distribution_processed.xlsx"
        )
    else:
        key = (
            f"{prefix}/"
            f"automation_name={automation_name}/"
            f"excel_archive/"
            f"run_date={run_date}/"
            f"distribution_processed.xlsx"
        )

    buffer = BytesIO()
    df.to_excel(buffer, index=False)
    buffer.seek(0)

    return upload_bytes_to_s3(
        bucket=bucket,
        key=key,
        content=buffer.read(),
        content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )


def archive_excel_with_status(
    distribution_excel_path: str,
    tableau_output_path: str,
    automation_name: str,
    filters: List[str],
    **context
) -> str:
    """
    Archive Excel file with status flags after all Glue jobs complete.
    Checks the status of each Glue job task and updates the Excel accordingly.

    Args:
        distribution_excel_path: Path to the distribution Excel file
        tableau_output_path: S3 path for output storage
        automation_name: Name of the automation
        filters: List of filter names
        context: Airflow context containing task instances

    Returns:
        S3 path to archived Excel file
    """
    try:
        logging.info("Archiving Excel file with status flags")

        # Read the original Excel file
        df = download_excel_from_sharepoint(distribution_excel_path)

        # Initialize status columns if they don't exist
        if "PROCESS_STATUS" not in df.columns:
            df["PROCESS_STATUS"] = "PENDING"

        if "ERROR_MESSAGE" not in df.columns:
            df["ERROR_MESSAGE"] = None

        # Get task instances from context to check Glue job statuses
        dag_run = context.get('dag_run')
        dag = context.get('dag')

        if dag_run and dag:
            from airflow.models import TaskInstance
            from airflow.utils.state import TaskInstanceState
            from airflow.utils.session import provide_session

            @provide_session
            def get_task_instances_for_dag_run(dag_id, run_id, session=None):
                """Get all task instances for a DAG run"""
                return session.query(TaskInstance).filter(
                    TaskInstance.dag_id == dag_id,
                    TaskInstance.run_id == run_id
                ).all()

            try:
                # Get all task instances for this DAG run
                task_instances = get_task_instances_for_dag_run(
                    dag_id=dag.dag_id,
                    run_id=dag_run.run_id
                )

                # Create a dictionary for quick lookup
                task_status_map = {
                    ti.task_id: ti.state
                    for ti in task_instances
                    if ti.task_id.startswith('glue_job_row_')
                }

                # Check status of each Glue job task
                for i, row in df.iterrows():
                    task_id = f"glue_job_row_{i}"
                    state = task_status_map.get(task_id)

                    if state:
                        if state == TaskInstanceState.SUCCESS:
                            df.at[i, "PROCESS_STATUS"] = "SENT"
                            # PDF_S3_PATH would be set by Glue job, but we don't have it here
                            # The Glue job should write this info somewhere accessible
                            df.at[i, "ERROR_MESSAGE"] = None
                        elif state == TaskInstanceState.FAILED:
                            df.at[i, "PROCESS_STATUS"] = "FAILED"
                            # Find the task instance to get error details
                            ti = next((t for t in task_instances if t.task_id == task_id), None)
                            if ti and hasattr(ti, 'error') and ti.error:
                                error_msg = str(ti.error)[:500]  # Limit length
                                df.at[i, "ERROR_MESSAGE"] = error_msg
                            else:
                                df.at[i, "ERROR_MESSAGE"] = f"Glue job task failed: {task_id}"
                        elif state == TaskInstanceState.SKIPPED:
                            df.at[i, "PROCESS_STATUS"] = "SKIPPED"
                            df.at[i, "ERROR_MESSAGE"] = f"Glue job task skipped: {task_id}"
                        else:
                            df.at[i, "PROCESS_STATUS"] = "PENDING"
                            df.at[i, "ERROR_MESSAGE"] = f"Glue job task state: {state}"
                    else:
                        # Task instance not found, mark as unknown
                        df.at[i, "PROCESS_STATUS"] = "UNKNOWN"
                        df.at[i, "ERROR_MESSAGE"] = f"Task instance not found: {task_id}"

            except Exception as e:
                logging.warning(f"Could not query task instances: {str(e)}")
                # If we can't query, mark all as unknown
                for i, row in df.iterrows():
                    if df.at[i, "PROCESS_STATUS"] == "PENDING":
                        df.at[i, "PROCESS_STATUS"] = "UNKNOWN"
                        df.at[i, "ERROR_MESSAGE"] = f"Could not determine task status: {str(e)}"

        # Store archived Excel in S3, one file per tableau page name (same structure as PDF paths)
        excel_s3_paths = []
        tableau_page_col = "TABLEAU PAGE NAME"
        if tableau_page_col in df.columns:
            for page_name, group_df in df.groupby(tableau_page_col, sort=False):
                path = store_excel_to_s3(
                    tableau_output_path=tableau_output_path,
                    automation_name=automation_name,
                    df=group_df,
                    tableau_page_name=page_name,
                )
                excel_s3_paths.append(path)
        else:
            path = store_excel_to_s3(
                tableau_output_path=tableau_output_path,
                automation_name=automation_name,
                df=df,
            )
            excel_s3_paths.append(path)

        primary_path = excel_s3_paths[0] if excel_s3_paths else ""
        logging.info(f"Excel archive stored at: {primary_path}" + (
            f" (and {len(excel_s3_paths) - 1} more by tableau_page_name)" if len(excel_s3_paths) > 1 else ""
        ))
        for p in excel_s3_paths:
            logging.info(f"  {p}")
        logging.info(f"Status summary: {df['PROCESS_STATUS'].value_counts().to_dict()}")

        return primary_path

    except Exception as e:
        logging.error("=" * 80)
        logging.error(f"ERROR in archive_excel_with_status: {str(e)}")
        logging.exception("Full traceback:")
        logging.error("=" * 80)
        raise


config = load_config()

# ---- Generate DAGs dynamically ----
for automation in config["data"]:
    automation_name = automation["automation"].replace(" ", "_")
    for wf in automation["config"]["workflow_settings"]:
        dag_id = f"{automation_name}_{wf['name']}"
        env = Variable.get("env")
        dag = DAG(
            dag_id=dag_id,
            schedule=wf["cron"],
            start_date=datetime(2024, 1, 1),
            catchup=False,
            on_failure_callback=email_alert,
        )

        workflow_name = wf['name']
        workbook_name = wf['workbook_name']
        workbook_id = wf['workbook_id']
        view_id = wf['view_id']
        view_name = wf['view_name']
        filters = wf['filters']
        distribution_excel_path = wf['file_path']['distribution_excel_path']
        # Replace {env} placeholder with actual environment value
        tableau_output_path = wf['file_path']['tableau_output_path'].replace('{env}', env)
        current_revision_number = wf['revision_control']['current_revision_number']
        email_subject = wf['email']['subject']
        email_body = wf['email']['body']
        smtp_host = conf.get('smtp', 'SMTP_HOST')
        smtp_port = conf.getint('smtp', 'SMTP_PORT')
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')
        tableau_base_url = Variable.get("tableau_base_url")
        tableau_site_content_url = Variable.get("tableau_site_content_url")

        start_task = DummyOperator(task_id='start', dag=dag)
        end_task = DummyOperator(task_id='end', dag=dag)

        validate_current_revision = PythonOperator(
            task_id="validate_current_revision",
            python_callable=validate_revision_task,
            op_kwargs={
                "current_revision_number": current_revision_number,
                "workbook_id": workbook_id,
                "workbook_name": workbook_name
            },
            dag=dag
        )

        # Read Excel file once and create tasks for each row
        df = download_excel_from_sharepoint(distribution_excel_path)
        has_cc_column = "CC" in df.columns
        glue_job_tasks = []

        # keep the template intact
        subject_template = email_subject

        for i, row in df.iterrows():
            email = row['EMAIL']
            tableau_page_name = row['TABLEAU PAGE NAME']

            # Safely parse CC column (comma-separated emails) into a list
            cc_list = []
            if has_cc_column:
                cc_raw = row["CC"]
                if pd.notna(cc_raw):
                    parts = [p.strip() for p in str(cc_raw).split(",") if p and p.strip()]
                    cc_list = parts

            # Reset params per row
            params = {}

            filter_values = {
                f: row[f.upper()]
                for f in filters
                if f.upper() in row
            }

            filter_display_parts = []

            # Build API filter params (for Tableau API) and email sub text
            for filter_name, filter_value in filter_values.items():
                if filter_value and str(filter_value).upper() != "(ALL)":
                    params[f"vf_{filter_name}"] = filter_value

                    # Email subject text in readable format
                    filter_display_parts.append(
                        f"{filter_name.title()} : {filter_value}"
                    )

            filter_display_text = ", ".join(filter_display_parts)

            # Build row-specific subject
            if filter_display_text:
                email_subject = subject_template.replace("{filters}", filter_display_text)
            else:
                email_subject = subject_template.replace(" | {filters}", "")

            # Create a unique task ID for each row
            task_id = f"glue_job_row_{i}"
            script_args = {
                "--smtp_host": str(smtp_host),
                "--smtp_port": str(smtp_port),
                "--smtp_from": str(smtp_from),
                "--smtp_pwd": str(smtp_pwd),
                "--email": str(email),
                "--cc_emails": json.dumps(cc_list),
                "--email_subject": str(email_subject),
                "--email_body": str(email_body),
                "--tableau_page_name": str(tableau_page_name),
                "--filter_values": json.dumps(filter_values),
                "--api_filter_params": json.dumps(params),
                "--workbook_name": str(workbook_name),
                "--view_id": str(view_id),
                "--tableau_output_path": str(tableau_output_path),
                "--automation_name": str(automation_name),
                "--row_idx": str(i),
                "--tableau_base_url": str(tableau_base_url),
            }
            if tableau_site_content_url:
                script_args["--tableau_site_content_url"] = str(tableau_site_content_url)
            # Create Glue job task for this row
            glue_job_task = GlueJobOperator(
                task_id=task_id,
                job_name=f"tableau-report-distribution-{env}-invh",
                script_args=script_args,
                pool="glue_pool",
                dag=dag,
            )

            glue_job_tasks.append(glue_job_task)

        # Create archive task that runs after all Glue jobs complete (success or fail)
        archive_excel_task = PythonOperator(
            task_id="archive_excel_with_status",
            python_callable=archive_excel_with_status,
            op_kwargs={
                "distribution_excel_path": distribution_excel_path,
                "tableau_output_path": tableau_output_path,
                "automation_name": automation_name,
                "filters": filters
            },
            trigger_rule=TriggerRule.ALL_DONE,  # Run regardless of Glue job success/failure
            dag=dag
        )

        # Define dependencies: all glue jobs run in parallel after validation, then archive
        if glue_job_tasks:
            start_task >> validate_current_revision >> glue_job_tasks >> archive_excel_task >> end_task
        else:
            start_task >> validate_current_revision >> archive_excel_task >> end_task

        globals()[dag_id] = dag
