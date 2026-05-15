from datetime import datetime
from datetime import timedelta
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from airflow.operators.python_operator import PythonOperator
from custom.common.create_dag import create_dag
from custom.common.email_alert import _get_smtp_obj
from custom.common.email_alert import _get_ssm_value
from github import Github
from airflow.configuration import conf

obj = _get_smtp_obj()
ALERT_TO = _get_ssm_value('/apps/airflow/alert_recipient')
GITHUB_TOKEN = _get_ssm_value('/apps/ci-cd/github-access-token')

default_args = {
    'owner': 'owner',
    'depends_on_past': False,
    'start_date': datetime(2023, 6, 5),
    'retries': 1
}

# Create the DAG using the function
repository_param = {"repository": ["invitation-homes/datalake-airflow-jobs",
                                   "invitation-homes/datalake-glue-jobs",
                                   "invitation-homes/snowflake-datalake-schema",
                                   "invitation-homes/datalake-dbt-jobs",
                                   "invitation-homes/img-reports-scripts"
                                   ]
                    }

# 0 13 * * 1 (utc) ----> (ust) every monday morning at 9:00 am as per UStime
dag = create_dag(dag_id='datalake_weekly_relese_email',
                 schedule_interval="0 13 * * 1",
                 start_date=datetime(2023, 6, 5),
                 description="This code sends an email containing the details of GitHub releases for multiple repositories.",
                 params=repository_param,
                 concurrency=1, max_active_runs=1,
                 dagrun_timeout=timedelta(minutes=60), catchup=False,
                 default_args=default_args)


def github_release_send_email(**kwargs):
    repository_list = kwargs['dag_run'].conf.get('repository')
    email_body = ""
    obj = _get_smtp_obj()
    smtp_from = conf.get('smtp', 'SMTP_MAIL_FROM')
    g = Github(GITHUB_TOKEN)

    today = datetime.utcnow().date()
    last_week_monday = today - timedelta(days=today.weekday()) - timedelta(days=7)
    last_week_friday = last_week_monday + timedelta(days=4)
    email_subject = f"DnA Release notes {last_week_monday.strftime('%Y-%m-%d')} - {last_week_friday.strftime('%Y-%m-%d')}"

    for repository_name in repository_list:
        repo = g.get_repo(repository_name)
        today = datetime.utcnow().date()
        last_week = today - timedelta(days=7)
        releases = repo.get_releases()
        if releases.totalCount == 0:
            email_body += f"<br>No releases found for repository <b>{repository_name}</b>.<br>"
        else:
            print("IN ELSE")
            recent_releases = [release for release in releases
                               if release.published_at.date() > last_week]
            for release in recent_releases:
                email_body += f"<h3>{repository_name}</h3><br>"
                email_body += f"<b>Release</b>   : {release.title}<br>"
                email_body += f"<b>Version</b>   : {release.tag_name}<br>"
                email_body += f"<b>Release URL</b>: <a href={release.html_url}>{release.html_url}</a><br>"
                email_body += f"<b>Changes included</b>      : <br>{release.body}<br><hr>"
    html = f"<p>Hello Team,</p><p>Please find below the releases made within the previous week in the Data and Analytics team repositories.</p><p>{email_body} <br></p>"
    message = MIMEMultipart("alternative")
    message["Subject"] = email_subject
    print("subject :", message)
    message.attach(MIMEText(html, "html"))
    obj.sendmail(
        to_addrs=ALERT_TO,
        from_addr=smtp_from, msg=message.as_string()
    )


run_task = PythonOperator(
    task_id='run_task',
    python_callable=github_release_send_email,
    dag=dag,
    provide_context=True
)
