from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime, timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from custom.common.batch import new_batch
import json
from airflow.models import Variable
import ast
import pendulum
from custom.common.email_alert import email_alert


default_args = {
    "owner": "data-and-analytics",
    'start_date': pendulum.datetime(2024, 1, 12, tz="America/Chicago"),
    "provide_context": True,
    "retries": 0,
}

dag = DAG(
    "salesforce-workflow",
    default_args=default_args,
    catchup=False,
    schedule_interval="0 5 * * *",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    params={
        "salesforce": """{
            "id": "Salesforce",
            "start_window": null,
            "end_window": null,
            "window": 1
        }"""
    },
)


def start_batch(batch_key, **kwargs):
    info_string = Variable.get("Salesforce_Tables_Info")
    info = ast.literal_eval(info_string)
    batch_info = kwargs["dag_run"].conf.get("salesforce")
    if batch_info is None:
        batch = new_batch(info.get(batch_key))
        kwargs["ti"].xcom_push(key=info.get(batch_key), value=batch.get("batch_id"))
    else:
        batch_info = json.loads(batch_info)
        batch = new_batch(
            info.get(batch_key),
            batch_info.get("start_window"),
            batch_info.get("end_window"),
            batch_info.get("window"),
        )
        kwargs["ti"].xcom_push(key=info.get(batch_key), value=batch.get("batch_id"))
    kwargs["ti"].xcom_push(
        key="start_window",
        value=str(
            datetime.strptime(
                str(batch.get("start_timestamp")), "%Y-%m-%d %H:%M:%S"
            ).strftime("%Y-%m-%d")
        ),
    )
    kwargs["ti"].xcom_push(
        key="end_window",
        value=str(
            datetime.strptime(
                str(batch.get("end_timestamp")), "%Y-%m-%d %H:%M:%S"
            ).strftime("%Y-%m-%d")
        ),
    )


# This is Top Level Code but don't have any API calls
tasks = []
array_elements = Variable.get("Salesforce_Table_Names").strip("[]").split(",")
for table in [element.strip("'") for element in array_elements]:
    task = PythonOperator(
        task_id=f"start_{table}_batch",
        python_callable=start_batch,
        op_kwargs={"batch_key": table},
        provide_context=True,
        dag=dag,
    )
    tasks.append(task)

run_dbt_task = DBTOperator(
    task_id="salesforce_dbt_job",
    job_name=f"salesforce-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        """dbt run --select tag:salesforce --vars '{"incoming_calls_batch_id": "{{ ti.xcom_pull(key="Incoming Calls")}}"
        ,"showing_batch_id": "{{ ti.xcom_pull(key="Showing")}}"
        ,"property_issues_batch_id": "{{ ti.xcom_pull(key="Property Issues")}}"
        ,"acqpipeline_batch_id": "{{ ti.xcom_pull(key="Acq Pipeline")}}"
        ,"listing_batch_id": "{{ ti.xcom_pull(key="Listing")}}"
        ,"rehab_batch_id": "{{ ti.xcom_pull(key="Rehab")}}"
        ,"user_batch_id": "{{ ti.xcom_pull(key="User")}}"
        ,"listingagentassignment_batch_id": "{{ ti.xcom_pull(key="Listing Agent Assignment")}}"
        ,"btrproject_batch_id": "{{ ti.xcom_pull(key="BTR Project")}}"
        ,"btrfloorplan_batch_id": "{{ ti.xcom_pull(key="BTR Floor Plan")}}"
        ,"elevation_batch_id": "{{ ti.xcom_pull(key="BTR Elevation")}}"
        ,"amenity_batch_id": "{{ ti.xcom_pull(key="BTR Amenity")}}"
        ,"acqbudgetwalk2_batch_id": "{{ ti.xcom_pull(key="Acq Budget walk2")}}"
        ,"delinquency_batch_id": "{{ ti.xcom_pull(key="Delinquency")}}"
        ,"property_salesforce_batch_id": "{{ ti.xcom_pull(key="Property")}}"
        ,"rehab_salesforce_batch_id": "{{ ti.xcom_pull(key="Rehab")}}"
        ,"violations_batch_id": "{{ ti.xcom_pull(key="Violations")}}"
        ,"yardirentroll_batch_id": "{{ ti.xcom_pull(key="Yardi Rent Roll")}}"
        ,"tenant_card_batch_id": "{{ ti.xcom_pull(key="Tenant Card")}}"
        ,"owner_entity_id": "{{ ti.xcom_pull(key="Owner Entity")}}"
        ,"ownership_id": "{{ ti.xcom_pull(key="Ownership")}}"
        ,"tenant_app_batch_id": "{{ ti.xcom_pull(key="Tenant APP") }}"
        ,"renewal_term_batch_id": "{{ ti.xcom_pull(key="Renewal Term") }}"
        ,"listing_term_batch_id": "{{ ti.xcom_pull(key="Listing Term") }}"
        ,"deposit_accounting_checklist_batch_id": "{{ ti.xcom_pull(key="Deposit Accounting Checklist") }}"
        ,"salesforce_startdate": "{{ ti.xcom_pull(key="start_window")}}"
        ,"salesforce_enddate": "{{ ti.xcom_pull(key="end_window")}}"
        ,"resident_recovery_review_batch_id": "{{ ti.xcom_pull(key="Resident Recovery Review")}}"
        ,"resident_charge_back_batch_id": "{{ ti.xcom_pull(key="Resident Charge Back")}}"
        ,"chargeback_dispute_batch_id": "{{ ti.xcom_pull(key="Chargeback Dispute")}}"
        ,"renewal_batch_id": "{{ ti.xcom_pull(key="Renewal")}}"
        ,"renewal_response_batch_id": "{{ ti.xcom_pull(key="Renewal Response")}}"
        ,"air_filter_program_subscription_batch_id": "{{ ti.xcom_pull(key="Air Filter Program Subscription") }}"
        ,"renewal_workflow_response_batch_id": "{{ ti.xcom_pull(key="Renewal Workflow Response") }}"
        ,"community_batch_id": "{{ ti.xcom_pull(key="Community") }}"
        ,"operating_portfolio_configuration_batch_id": "{{ ti.xcom_pull(key="Operating Portfolio Configuration")}}"
        ,"processinstance_batch_id": "{{ ti.xcom_pull(key="Process Instance") }}"
        ,"processinstancestep_batch_id": "{{ ti.xcom_pull(key="Process Instance Step") }}"
        ,"resident_charge_back_history_batch_id": "{{ ti.xcom_pull(key="Resident Charge Back History") }}"
        ,"deposit_accounting_audit_batch_id": "{{ ti.xcom_pull(key="Deposit Accounting Audit") }}"
        ,"resident_recovery_fee_batch_id": "{{ ti.xcom_pull(key="Resident Recovery Fee") }}"
        ,"violation_infraction_history_batch_id": "{{ ti.xcom_pull(key="Violation Infraction History") }}"
        ,"account_batch_id": "{{ ti.xcom_pull(key="Account") }}"
        ,"contact_batch_id": "{{ ti.xcom_pull(key="Contact") }}"
        ,"acq_payment_batch_id": "{{ ti.xcom_pull(key="Acq Payment") }}"
        ,"disposition_batch_id": "{{ ti.xcom_pull(key="Disposition") }}"
        ,"resident_damage_type_config_batch_id": "{{ ti.xcom_pull(key="Resident Damage Type Config") }}"
        ,"region_batch_id": "{{ ti.xcom_pull(key="Region") }}"
        ,"acquisition_batch_id": "{{ ti.xcom_pull(key="Acquisition") }}"
        ,"work_item_batch_id": "{{ ti.xcom_pull(key="Work Item") }}"
        ,"violation_infraction_batch_id": "{{ ti.xcom_pull(key="Violation Infraction") }}"
        ,"opportunity_batch_id": "{{ ti.xcom_pull(key="Opportunity") }}"
        ,"property_of_interest_batch_id": "{{ ti.xcom_pull(key="Property of Interest") }}"
        ,"prospect_inquiry_batch_id": "{{ ti.xcom_pull(key="Prospect Inquiry") }}"
        ,"delinquency_snapshot_batch_id": "{{ ti.xcom_pull(key="Delinquency Snapshot") }}"
        }' """
    ],
    dag=dag,
)


tasks >> run_dbt_task

default_args = {
    "owner": "data-and-analytics",
    "start_date": datetime(2024, 1, 12),
    "provide_context": True,
    "retries": 0,
}


dag_hourly = DAG(
    "salesforce_workflow_hourly",
    default_args=default_args,
    catchup=False,
    schedule_interval="30 * * * *",
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600),
    on_failure_callback=email_alert,
    params={
        "salesforce": """{
            "id": "Salesforce",
            "start_window": null,
            "end_window": null,
            "window": 1
        }"""
    },
)


def start_batch_hourly(batch_key, **kwargs):
    info_string = Variable.get("Salesforce_hourly_Tables_Info")
    info = ast.literal_eval(info_string)

    batch_info = kwargs["dag_run"].conf.get("salesforce")

    now = datetime.now()

    end_time = now + timedelta(hours=1)

    if batch_info is None:
        batch = new_batch(info.get(batch_key))
    else:
        batch_info = json.loads(batch_info)
        batch = new_batch(
            info.get(batch_key),
            now.strftime("%Y-%m-%d %H:%M:%S"),  # start_window
            end_time.strftime("%Y-%m-%d %H:%M:%S"),  # end_window
            batch_info.get("window"),
        )

    kwargs["ti"].xcom_push(key=info.get(batch_key), value=batch.get("batch_id"))

    start_window_with_delta = now - timedelta(days=1)
    end_window_with_delta = end_time

    start_window_str = start_window_with_delta.strftime("%Y-%m-%d %H:%M:%S")
    end_window_str = end_window_with_delta.strftime("%Y-%m-%d %H:%M:%S")

    kwargs["ti"].xcom_push(
        key="start_window",
        value=str(
            datetime.strptime(start_window_str, "%Y-%m-%d %H:%M:%S").strftime("%Y-%m-%d")
        ),
    )
    kwargs["ti"].xcom_push(
        key="end_window",
        value=str(
            datetime.strptime(end_window_str, "%Y-%m-%d %H:%M:%S").strftime("%Y-%m-%d")
        ),
    )


# This is Top Level Code but don't have any API calls
hourly_tasks = []
array_elements_hourly = (
    Variable.get("Salesforce_Table_Names_hourly").strip("[]").split(",")
)
for table in [element.strip("'") for element in array_elements_hourly]:
    task_hourly = PythonOperator(
        task_id=f"start_{table}_hourly_batch",
        python_callable=start_batch_hourly,
        op_kwargs={"batch_key": table},
        provide_context=True,
        dag=dag_hourly,
    )
    hourly_tasks.append(task_hourly)


run_dbt_task_hourly = DBTOperator(
    task_id="salesforce_dbt_job_hourly",
    job_name=f"salesforce-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=120,
    steps_override=[
        """dbt run --select "rcz_acqbudgetwalk2 rcz_delinquency rcz_violations rcz_yardirentroll " --vars '{
        "acqbudgetwalk2_batch_id": "{{ ti.xcom_pull(key="Acq Budget walk2")}}"
        ,"delinquency_batch_id": "{{ ti.xcom_pull(key="Delinquency")}}"
        ,"violations_batch_id": "{{ ti.xcom_pull(key="Violations")}}"
        ,"yardirentroll_batch_id": "{{ ti.xcom_pull(key="Yardi Rent Roll")}}"
        ,"salesforce_startdate": "{{ ti.xcom_pull(key="start_window")}}"
        ,"salesforce_enddate": "{{ ti.xcom_pull(key="end_window")}}"
        }' """
    ],
    dag=dag_hourly,
)


for task in hourly_tasks:
    task >> run_dbt_task_hourly
run_dbt_task_hourly
