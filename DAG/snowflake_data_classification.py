from airflow import DAG
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Param, Variable
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from datetime import timedelta
import airflow.utils.dates
from custom.common.email_alert import email_alert, email_on_success
from airflow.utils.trigger_rule import TriggerRule

# ---------------------------
# Default DAG arguments
# ---------------------------
default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'snowflake_data_classification_pipeline',
    default_args=default_args,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600),
    params={
        "classify_tables": Param(
            default=False,
            type="boolean",
            description="Set to True to classify tables."
        ),
        "tables_to_classify": Param(
            default=None,
            type=["string", "null"],
            description=(
                "Tables to classify, in the format ('DB.SCHEMA.TABLE1','DB.SCHEMA.TABLE2'). "
                "For a single table, include a trailing comma, e.g. ('DB.SCHEMA.TABLE',). "
                "If provided, only these tables will be classified; classify_from_date and classify_to_date parameters will be ignored."
            )
        ),
        "classify_from_date": Param(
            default=None,
            type=["string", "null"],
            description=(
                "Start date (YYYY-MM-DD) to classify tables created or DDL modified from this date. "
                "Applies only if tables_to_classify is not provided. "
                "This parameter is mandatory when 'tables_to_classify' is not provided."
                "Example: 2025-05-01"
            )
        ),
        "classify_to_date": Param(
            default=None,
            type=["string", "null"],
            description=(
                "End date (YYYY-MM-DD) to classify tables created or DDL modified up to this date. "
                "Applies only if tables_to_classify is not provided. "
                "This parameter is mandatory when 'tables_to_classify' is not provided."
                "Example: 2025-05-30"
            )
        ),
        "generate_report": Param(
            default=False,
            type="boolean",
            description="Set to True to generate the classification report."
        ),
        "tables_list": Param(
            default=None,
            type=["string", "null"],
            description=(
                "Tables to include in the report, in the format ('DB.SCHEMA.TABLE1','DB.SCHEMA.TABLE2'). "
                "For a single table, include a trailing comma, e.g. ('DB.SCHEMA.TABLE',). "
                "If provided, only these tables will be used; report_from_date, report_to_date date filters will be ignored."
            )
        ),
        "report_from_date": Param(
            default=None,
            type=["string", "null"],
            description=(
                "Start date (YYYY-MM-DD) for the classification report window. "
                "Applies only when tables_list is not provided. "
                "This parameter is mandatory when 'tables_list' is not provided."
                "Example: 2025-05-01"
            )
        ),
        "report_to_date": Param(
            default=None,
            type=["string", "null"],
            description=(
                "End date (YYYY-MM-DD) for the classification report window. "
                "Applies only when tables_list is not provided. "
                "This parameter is mandatory when 'tables_list' is not provided."
                "Example: 2025-05-30"
            )
        ),
        "load_sensitive_columns_to_sf": Param(
            default=False,
            type="boolean",
            description="Set to True to load sensitive columns from Sharepoint to Snowflake."
        ),
        "sharepoint_file_name": Param(
            default=None,
            type=["string", "null"],
            description=(
                "SharePoint file path under SnowflakeSensitiveDataReport/{env}, where {env} is DEV, QA, or PROD. Example: sensitive_columns_list.xlsx. "
                "Filters only rows with MASKING_RECOMMENDED(Y/N)='Y' from the sheet MASKING_RECOMMENDATION. The sheet must contains only PROD environment column details, "
                "which are expanded to DEV and QA for consistency. Allowed databases: "
                "'PROD_RZ', 'PROD_RCZ', 'PROD_TZ', 'PROD_CZ', 'PROD_SECURITY', 'PROD_AUDIT', "
                "'PROD_AL', 'PROD_MULESOFT', 'SECURITY', 'QUALITY'."
            )
        ),
    },
    on_failure_callback=email_alert,
    on_success_callback=email_on_success
)

# ---------------------------
# Utility function
# ---------------------------


def str_or_none(value):
    return "None" if value is None else value

# ---------------------------
# Branching logic
# ---------------------------


def decide_next_task(**kwargs):
    params = kwargs["params"]
    if params.get("classify_tables"):
        return "classify_tables"
    elif params.get("generate_report"):
        return "generate_classification_report"
    elif params.get("load_sensitive_columns_to_sf"):
        return "load_sensitive_columns_to_snowflake"
    else:
        return "end_pipeline"

# ---------------------------
# Start & End Dummy tasks
# ---------------------------


start_pipeline = DummyOperator(task_id='start_pipeline', dag=dag)
end_pipeline = DummyOperator(task_id='end_pipeline', trigger_rule=TriggerRule.NONE_FAILED, dag=dag)

# ---------------------------
# Branch operator
# ---------------------------
branch_task = BranchPythonOperator(
    task_id="branch_task",
    python_callable=decide_next_task,
    provide_context=True,
    dag=dag
)

env = Variable.get("env")
sharepoint_site_id = Variable.get("sharepoint_site_id")
sharepoint_drive_id = Variable.get("sharepoint_drive_id")

# ---------------------------
# Python callables for Glue jobs
# ---------------------------


def run_classify_tables(**kwargs):
    params = kwargs["params"]
    glue_task = GlueJobOperator(
        task_id="classify_tables_glue",
        job_name=f'snowflake-data-classification-{env}-invh',
        script_args={
            '--action': 'classify_tables',
            '--tables_to_classify': str_or_none(params.get("tables_to_classify")),
            '--classify_from_date': str_or_none(params.get("classify_from_date")),
            '--classify_to_date': str_or_none(params.get("classify_to_date")),
        },
        region_name="us-east-1",
        dag=dag
    )
    return glue_task.execute(context=kwargs)


def run_generate_report(**kwargs):
    params = kwargs["params"]
    glue_task = GlueJobOperator(
        task_id="generate_classification_report_glue",
        job_name=f'snowflake-data-classification-{env}-invh',
        script_args={
            '--action': 'prepare_classification_report',
            '--report_from_date': str_or_none(params.get("report_from_date")),
            '--report_to_date': str_or_none(params.get("report_to_date")),
            '--tables_list': str_or_none(params.get("tables_list")),
            '--folder_name': str_or_none(env.upper()),
            '--sharepoint_site_id': str_or_none(sharepoint_site_id),
            '--sharepoint_drive_id': str_or_none(sharepoint_drive_id),

        },
        region_name="us-east-1",
        dag=dag
    )
    return glue_task.execute(context=kwargs)


def run_load_sensitive_columns(**kwargs):
    params = kwargs["params"]
    glue_task = GlueJobOperator(
        task_id="load_sensitive_columns_to_snowflake_glue",
        job_name=f'snowflake-data-classification-{env}-invh',
        script_args={
            '--action': 'load_sensitive_columns',
            '--sharepoint_file_name': str_or_none(params.get("sharepoint_file_name")),
            '--folder_name': str_or_none(env.upper()),
            '--sharepoint_site_id': str_or_none(sharepoint_site_id),
            '--sharepoint_drive_id': str_or_none(sharepoint_drive_id),
        },
        region_name="us-east-1",
        dag=dag
    )
    return glue_task.execute(context=kwargs)

# ---------------------------
# PythonOperator tasks
# ---------------------------


classify_tables_task = PythonOperator(
    task_id="classify_tables",
    python_callable=run_classify_tables,
    provide_context=True,
    dag=dag
)

generate_report_task = PythonOperator(
    task_id="generate_classification_report",
    python_callable=run_generate_report,
    provide_context=True,
    dag=dag
)

load_sensitive_columns_task = PythonOperator(
    task_id="load_sensitive_columns_to_snowflake",
    python_callable=run_load_sensitive_columns,
    provide_context=True,
    dag=dag
)

# ---------------------------
# DAG Flow
# ---------------------------
start_pipeline >> branch_task
branch_task >> [classify_tables_task, generate_report_task, load_sensitive_columns_task, end_pipeline]
classify_tables_task >> end_pipeline
generate_report_task >> end_pipeline
load_sensitive_columns_task >> end_pipeline
