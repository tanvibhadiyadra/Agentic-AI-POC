from datetime import datetime, timedelta
import ast
import logging
import smtplib
from smtplib import SMTPException
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from airflow import DAG
from airflow.configuration import conf
from airflow.operators.python_operator import PythonOperator
from airflow.models import Variable
import boto3
from botocore.exceptions import EndpointConnectionError, BotoCoreError, ClientError
import pytz
from custom.common.email_alert import email_alert
from collections import defaultdict

default_args = {
    'owner': 'data-and-analytics',
    'start_date': datetime(2025, 1, 1),
    'provide_context': True,
    'retries': 1,
    'max_active_runs': 1,
}

dag = DAG(
    'AWS-RESOURCE-COST-MONITOR',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 6 * * *',
    on_failure_callback=email_alert,
    dagrun_timeout=timedelta(minutes=240)
)


def get_aws_client():
    """
    Get the required AWS Cost Explorer client.
    :return: client object, or an error message if an exception occurs.
    """
    try:
        # Try to create the AWS client
        client = boto3.client('ce', region_name='us-east-1')
        return client
    except EndpointConnectionError as e:
        # Raised when there is an issue connecting to the AWS endpoint (e.g., network issues)
        logging.error("Endpoint connection error occurred: %s", e)
        raise
    except ClientError as e:
        # Handle IAM-related access issues
        if e.response['Error']['Code'] == 'AccessDenied':
            logging.error("Access Denied: role does not have permission to perform this action.")
            raise
        elif e.response['Error']['Code'] == 'UnauthorizedOperation':
            logging.error("Unauthorized Operation: role is not authorized to perform.")
            raise
        else:
            # For any other AWS-related error
            logging.error("AWS ClientError occurred: %s", e.response['Error']['Message'])
            raise

    except BotoCoreError as e:
        # A base class for all botocore errors (handles general issues with AWS SDK)
        logging.error("BotoCoreError occurred: %s", e)
        raise

    except Exception as e:
        # Any other unexpected exceptions
        logging.error("An unexpected error occurred while creating the AWS client: %s", e)
        raise


def calculate_time_period_duration(start_date, end_date):
    """
    Calculate the duration of the time period in days.
    :param start_date: The start date of the period (datetime object).
    :param end_date: The end date of the period (datetime object).
    :return: The duration of the time period in days.
    """
    start_date = datetime.strptime(start_date, '%Y-%m-%d')
    end_date = datetime.strptime(end_date, '%Y-%m-%d')
    duration = (end_date - start_date).days
    return duration


def get_previous_day_time_period():
    """
    Get the time period for the previous day (current date - 1).
    :return: The start and end datetime objects for the previous day.
    """
    end_date = datetime.utcnow()
    start_date = end_date - timedelta(days=1)
    return start_date, end_date


def get_last_30_days_time_period():
    """
    Get the start and end datetime for the last 30 days.
    :return: The start and end datetime objects for the last 30 days.
    """
    end_date = datetime.now() - timedelta(days=1)
    start_date = end_date - timedelta(days=30)
    return start_date, end_date


def get_cost_and_usage_metrics(start_date: datetime, end_date: datetime,
                               services: list, granularity: str):
    """
    Make the AWS Cost Explorer API call to fetch cost and usage metrics.
    :param start_date: The start date for the period (datetime object).
    :param end_date: The end date for the period (datetime object).
    :param services: List of services to filter (e.g., ['S3', 'AWS Glue', 'DMS']).
    :param granularity: Granularity for the data ('DAILY' or 'MONTHLY').
    :return: The raw response from AWS Cost Explorer API.
    """
    try:
        # Convert time from UTC to IST (India Standard Time)
        ist = pytz.timezone('Asia/Kolkata')
        start = start_date.replace(tzinfo=pytz.utc).astimezone(ist)
        end = end_date.replace(tzinfo=pytz.utc).astimezone(ist)
        # Assuming `get_aws_client()` returns a valid boto3 client
        client_obj = get_aws_client()

        # Make the Cost Explorer API call with the provided filter for services
        response = client_obj.get_cost_and_usage(
            TimePeriod={
                'Start': start.strftime('%Y-%m-%d'),
                'End': end.strftime('%Y-%m-%d')
            },
            Granularity=granularity,
            Filter={
                'Dimensions': {
                    'Key': 'SERVICE',
                    'Values': services
                }
            },
            GroupBy=[{
                "Type": "DIMENSION",
                "Key": "SERVICE"
            }],
            Metrics=["UnblendedCost"]
        )
        return response

    except ClientError as e:
        # AWS-specific exceptions
        error_code = e.response['Error']['Code']
        error_message = e.response['Error']['Message']
        logging.error("AWS ClientError occurred: %s - %s", error_code, error_message)
        raise

    except EndpointConnectionError as e:
        # Connection issues (like no internet or misconfigured endpoints)
        logging.error("EndpointConnectionError occurred: %s", e)
        raise

    except ValueError as e:
        # For any value-related issues (e.g., invalid dates, wrong format, etc.)
        logging.error("ValueError occurred: %s", e)
        raise

    except Exception as e:
        # General exception for unforeseen errors
        logging.error("An unexpected error occurred: %s", e)
        raise


def parse_cost_and_usage_response(response):
    """
    Parse the response from the AWS Cost Explorer API and
    create a dictionary of services with their cost and usage metrics.

    :param response: The raw response from AWS Cost Explorer API.
    :return: A dictionary with service names as keys and
             a list of UnblendedCost values for each time period.
    """
    service_metrics = {}

    if 'ResultsByTime' not in response:
        raise KeyError("No 'ResultsByTime' found in the response.")

    for result in response['ResultsByTime']:
        time_period = f"{result['TimePeriod']['Start']} to {result['TimePeriod']['End']}"

        if 'Groups' not in result:
            raise KeyError(f"No 'Groups' found for this period: {time_period}")

        if result['Groups']:
            for group in result['Groups']:
                if 'Keys' not in group or 'Metrics' not in group or 'UnblendedCost' not in group['Metrics']:
                    raise KeyError("Missing required keys in group")

                service = group['Keys'][0]
                try:
                    unblended_cost = float(group['Metrics']['UnblendedCost']['Amount'])
                except (KeyError, ValueError) as e:
                    logging.error("Error parsing UnblendedCost for service %s: %s", service, e)
                    continue

                if service not in service_metrics:
                    service_metrics[service] = []

                service_metrics[service].append({
                    'TimePeriod': time_period,
                    'UnblendedCost': unblended_cost
                })
        else:
            logging.warning("No cost data found for this period: %s", time_period)

    # Check if no data was found in 'ResultsByTime'
    if not service_metrics:
        logging.warning("No service cost data found in the response.")
    return service_metrics


def calculate_total_and_days(metrics):
    """
    Calculate the total cost and the total days for a list of metrics.
    :param metrics: A list of metrics containing 'TimePeriod' and 'UnblendedCost'.
    :return: A tuple (total_cost, total_days).
    """
    total_cost = 0
    total_days = 0
    for metric in metrics:
        time_period = metric['TimePeriod']
        start_date, end_date = time_period.split(' to ')
        # Get the number of days in the period
        duration = calculate_time_period_duration(start_date, end_date)
        total_cost += metric['UnblendedCost']
        total_days += duration
    return total_cost, total_days


def calculate_avg_cost(total_cost, total_days):
    """
    Calculate the average cost for the last 30 days.
    :param total_cost: The total cost over the period.
    :param total_days: The total number of days in the period.
    :return: The average cost.
    """
    return total_cost / total_days if total_days > 0 else 0


def check_if_exceeds_threshold(avg_cost, previous_day_cost, threshold_percentage):
    """
    Check if the average cost exceeds the previous day's cost by the given threshold percentage.
    :param avg_cost: The average cost for the last 30 days.
    :param previous_day_cost: The previous day's cost.
    :param threshold_percentage: The threshold percentage for comparison.
    :return: Boolean indicating whether the threshold is exceeded.
    """
    if previous_day_cost is not None and previous_day_cost > 0:
        threshold = avg_cost * (threshold_percentage / 100)
        upper_limit = avg_cost + threshold
        return previous_day_cost > upper_limit
    return False


def check_last_30_days_vs_previous_day(service_data, previous_day_data, threshold_percentage):
    """
    Compare the average UnblendedCost of the last 30 days with
        the UnblendedCost of the previous day.
    If the average exceeds the previous day's cost by more than the threshold.
    :param service_data: Dictionary containing
        service data for the last 30 days (list of time periods and costs).
    :param previous_day_data: Dictionary containing service data
        for the previous day (list of time periods and costs).
    :param threshold_percentage: The threshold percentage to compare against.
    :return: A dictionary with service data, average cost, previous day cost, and an exceed marker.
    """
    service_comparison = {}
    for service, metrics in service_data.items():
        # Calculate total cost and days for the last 30 days
        total_cost, total_days = calculate_total_and_days(metrics)
        # Calculate the average UnblendedCost for the last 30 days
        avg_cost = calculate_avg_cost(total_cost, total_days)
        # Check if the previous day's data exists for the service
        previous_day_cost = None
        if service in previous_day_data:
            previous_day_cost = previous_day_data[service][-1]['UnblendedCost']
        # Check if the average UnblendedCost exceeds the threshold
        exceeds_threshold = check_if_exceeds_threshold(avg_cost,
                                                       previous_day_cost, threshold_percentage)
        # Store the service data, average cost,
        # previous day's cost, and marker for exceeding threshold
        service_comparison[service] = {
            'AvgCostLast30Days': avg_cost,
            'PreviousDayCost': previous_day_cost,
            'ExceedsThreshold': exceeds_threshold
        }

    return service_comparison


def _get_smtp_obj():
    try:
        smtp_host = conf.get('smtp', 'SMTP_HOST')
        smtp_port = conf.getint('smtp', 'SMTP_PORT')
        smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
        smtp_pwd = conf.get('smtp', 'SMTP_PASSWORD')

        smtp_obj = smtplib.SMTP(smtp_host, smtp_port)
        smtp_obj.starttls()
        smtp_obj.login(smtp_from, smtp_pwd)

        return smtp_obj
    except SMTPException as e:
        logging.error("SMTP error occurred while setting up the connection: %s", e)
        raise
    except ConnectionError as e:
        logging.error("Connection error occurred: %s", e)
        raise
    except Exception as e:
        logging.error("An unexpected error occurred: %s", e)
        raise


def construct_email_body(exceeded_services):
    """
    Construct the HTML email body with a table displaying services that exceeded the cost threshold.
    :param exceeded_services: Dictionary with services that have exceeded the threshold.
    :return: HTML string representing the email body.
    """
    body = """
    <html>
    <body>
    <p>The following AWS services have exceeded the cost threshold for the last day:</p>
    <table border="1" cellpadding="5" cellspacing="0">
        <tr>
            <th>Service</th>
            <th>Average Cost (Last 30 Days)</th>
            <th>Previous Day Cost</th>
        </tr>
    """
    # Add rows for each service that exceeded the threshold
    for service, data in exceeded_services.items():
        avg_cost_last_30_days = round(data['AvgCostLast30Days'], 2)
        previous_day_cost = round(data['PreviousDayCost'], 2)

        avg_cost_last_30_days_str = f"${avg_cost_last_30_days:,.2f}"
        previous_day_cost_str = f"${previous_day_cost:,.2f}"
        body += f"""
        <tr>
            <td>{service}</td>
            <td>{avg_cost_last_30_days_str}</td>
            <td>{previous_day_cost_str}</td>
        </tr>
        """
    body += """
    </table>
    <p>Please review the details and take necessary actions.</p>
    </body>
    </html>
    """
    return body


def construct_combined_summary_body(service_costs, summary):
    """
    Construct the HTML email body with a table displaying a combined summary of AWS service costs:
    - Month-to-date cost.
    - Total cost for the previous day.
    :param service_costs: Dictionary containing AWS service names as
        keys and month-to-date costs as values.
    :param summary: Dictionary with service names as keys
        and their total costs for the previous day.
    :return: HTML string representing the combined summary email body.
    """
    body = """
    <html>
    <body>
    <p>The following is a summary of AWS service costs:</p>
    <table border="1" cellpadding="5" cellspacing="0">
        <tr>
            <th>Service</th>
            <th>Month Till Date Cost</th>
            <th>Yesterday's Total Cost</th>
        </tr>
    """
    for service in service_costs:
        month_till_date_cost = service_costs.get(service, 0.0)
        month_till_date_cost_str = f"${month_till_date_cost:,.2f}"

        total_cost_yesterday = summary.get(service, {}).get('TotalCost', 0.0)
        total_cost_yesterday_str = f"${total_cost_yesterday:,.2f}"

        body += f"""
        <tr>
            <td>{service}</td>
            <td>{month_till_date_cost_str}</td>
            <td>{total_cost_yesterday_str}</td>
        </tr>
        """
    body += """
    </table>
    <p>Please review the details above.</p>
    </body>
    </html>
    """
    return body


def send_summary_email(summary, service_costs, recipient_emails, env_value):
    """
    Send a summary email with all services' cost data and daily summary.
    :param service_comparison: Dictionary with all services and their cost data.
    :param service_costs: Dictionary with AWS service names and their daily costs.
    :param recipient_emails: List of recipient emails to send the summary email to.
    :param env_value: Environment value to customize the email subject.
    """
    subject_summary = f"AWS Resource Cost Summary for Data-and-Analytics-{env_value} Account"
    full_body = construct_combined_summary_body(service_costs, summary)
    obj = _get_smtp_obj()

    for recipient_email in recipient_emails:
        try:
            smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
            msg = MIMEMultipart('alternative')
            msg['From'] = smtp_from
            msg['To'] = recipient_email
            msg['Subject'] = subject_summary

            # MIME body in HTML format
            mime_body = MIMEText(full_body, 'html')
            msg.attach(mime_body)

            # Send the email
            obj.sendmail(to_addrs=recipient_email,
                         from_addr=smtp_from, msg=msg.as_string())

        except smtplib.SMTPRecipientsRefused:
            logging.warning("Recipient %s was refused, skipping.", recipient_email)
            continue

    obj.quit()  # Quit the SMTP session


def send_threshold_exceeding_email(exceeded_services, recipient_emails, env_value):
    """
    Send an email alert to multiple recipients if any service exceeds the cost threshold,
      along with a daily summary.
    :param exceeded_services: Dictionary with services that have exceeded the threshold.
    :param service_costs: Dictionary with AWS service names and their daily costs.
    :param recipient_emails: List of recipient emails to send the alert to.
    :param env_value: Environment value to customize the email subject.
    """
    if not exceeded_services:
        logging.info("No services exceeded the threshold. No email sent for exceeded services.")
        return
    subject_exceed = ("AWS Resource Cost Alert: Exceeding Threshold for "
                      f"Data-and-Analytics-{env_value} Account")
    body_exceed = construct_email_body(exceeded_services)

    obj = _get_smtp_obj()

    for recipient_email in recipient_emails:
        try:
            smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
            msg = MIMEMultipart('alternative')
            msg['From'] = smtp_from
            msg['To'] = recipient_email
            msg['Subject'] = subject_exceed

            # MIME body in HTML format
            mime_body = MIMEText(body_exceed, 'html')
            msg.attach(mime_body)

            # Send the email
            obj.sendmail(to_addrs=recipient_email,
                         from_addr=smtp_from, msg=msg.as_string())

        except smtplib.SMTPRecipientsRefused:
            logging.warning("Recipient %s was refused, skipping.", recipient_email)
            continue

    obj.quit()


def send_email(service_comparison, summary, service_costs, recipient_emails):
    """
    Handle sending both the threshold-exceeding email and the summary email.
    :param service_comparison: Dictionary with service data and comparison results.
    :param summary: Dictionary containing overall service cost data.
    :param service_costs: Dictionary containing daily costs of AWS services.
    :param recipient_emails: List of recipient emails to send the emails to.
    """
    # Filter services that exceed the threshold
    exceeded_services = {service: data for service, data in service_comparison.items()
                         if data['ExceedsThreshold']}
    env_value = Variable.get("env")

    # Send threshold-exceeding email if any services exceed the threshold
    send_threshold_exceeding_email(exceeded_services, recipient_emails, env_value)

    # Send summary email regardless of whether any services exceed the threshold
    send_summary_email(summary, service_costs, recipient_emails, env_value)


def parse_cost_data(cost_data):
    """
    Parse the given cost data and summarize the total costs for each service.

    :param cost_data: Dictionary where keys are service names and values
        are lists of dictionaries containing.
    :return: A dictionary with service names as keys and their total costs as values.
    """
    summary = {}
    for service, data in cost_data.items():
        total_cost = sum(item['UnblendedCost'] for item in data)
        summary[service] = {
            'TotalCost': total_cost
        }
    return summary


def extract_current_month_cost(response_data):
    """
    Extracts the total costs of AWS services for the current month from the given response data.
    :param response_data: List of dictionaries,
         where each dictionary contains services with cost data.
    :return: A dictionary with service names as keys
        and the corresponding total costs for the current month.
    """
    current_month = datetime.now().month
    current_year = datetime.now().year

    service_costs = defaultdict(float)

    for response in response_data:
        for service, records in response.items():
            for record in records:
                time_period = record['TimePeriod']
                cost = record['UnblendedCost']
                start_date_str = time_period.split(' to ')[0].strip()
                start_date = datetime.strptime(start_date_str, '%Y-%m-%d')

                if start_date.year == current_year and start_date.month == current_month:
                    service_costs[service] += cost

    return service_costs


def get_aws_alerts():
    """
    Fetches the cost and usage metrics for AWS services for the last 30 days
    and compares them to the previous day's data.
    If any service exceeds the specified threshold, an email alert is sent.
    """
    threshold_percentage = Variable.get("threshold_percentage", default_var=None)
    recipient_emails_str = Variable.get("recipient_emails", default_var=None)
    services_str = Variable.get("services", default_var=None)

    if threshold_percentage is None or recipient_emails_str is None or services_str is None:
        logging.error("Missing required Airflow variables")
        return

    recipient_emails = ast.literal_eval(recipient_emails_str)
    services = ast.literal_eval(services_str)

    # Get the start and end dates for the last 30 days
    start_30_days, end_30_days = get_last_30_days_time_period()
    if not start_30_days or not end_30_days:
        logging.error("Invalid date range for the last 30 days: %s to %s",
                      start_30_days, end_30_days)
        return

    response_30_days = get_cost_and_usage_metrics(start_30_days, end_30_days,
                                                  services, granularity='MONTHLY')
    service_data_30_days = parse_cost_and_usage_response(response_30_days)

    # Get the time period for the previous day
    start_prev_day, end_prev_day = get_previous_day_time_period()
    response_prev_day = get_cost_and_usage_metrics(start_prev_day, end_prev_day,
                                                   services, granularity='DAILY')
    service_data_prev_day = parse_cost_and_usage_response(response_prev_day)

    if not service_data_30_days or not service_data_prev_day:
        logging.warning("No valid data found for one or both of the time periods. Exiting.")
        return

    # Compare the average of last 30 days vs previous day
    service_comparison = check_last_30_days_vs_previous_day(service_data_30_days,
                                                            service_data_prev_day,
                                                            int(threshold_percentage))

    summary = parse_cost_data(service_data_prev_day)

    parse_current_month_costs = [service_data_30_days, service_data_prev_day]
    current_month_cost = extract_current_month_cost(parse_current_month_costs)

    send_email(service_comparison, summary, current_month_cost, recipient_emails)


# Define the PythonOperator to trigger the email sending task
send_aws_alerts = PythonOperator(
    task_id='send_aws_alerts',
    python_callable=get_aws_alerts,
    dag=dag
)

# Set task dependencies
send_aws_alerts
