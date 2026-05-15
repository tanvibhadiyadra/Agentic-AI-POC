from airflow import DAG
from datetime import timedelta
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.models import Variable
import airflow.utils.dates
from airflow.operators.dummy import DummyOperator
from ast import literal_eval
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule


default_args = {
    'owner': 'airflow',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0,
}

dag = DAG(
    'DQF_non_standardized_workflow_salesforce_dag_2',
    default_args=default_args,
    schedule_interval=None,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=600))

start_load = DummyOperator(task_id='start_load', dag=dag)

end_load = DummyOperator(task_id='end_load', dag=dag)
env = Variable.get("env")


def invoke_flow(args):
    config = args
    run_dbt_task = DBTOperator(
        task_id=f"{config}",
        job_name=f'quality-checks-{env}-invh',
        timeout=7200,
        check_interval=120,
        steps_override=[
            f'''dbt run --select non_standardized_dqf.py --vars '{{"non_standardized_dqf_config_name": "{config}.json" }}' '''
        ],
        dag=dag
    )

    return run_dbt_task


trigger_DQF_non_standardized_workflow_salesforce_dag_3 = TriggerDagRunOperator(
    task_id='trigger_DQF_non_standardized_workflow_salesforce_dag_3',
    trigger_dag_id='DQF_non_standardized_workflow_salesforce_dag_3',
    wait_for_completion=True,
    trigger_rule=TriggerRule.ALL_DONE,
    dag=dag,
)
variable_value = Variable.get("salesforce_non_standard_table_names_all", default_var=None)

if isinstance(variable_value, str):
    variable_value = literal_eval(variable_value)

# Access the specific config names list
config_names_list = variable_value["salesforce_non_standard_table_names_set2"]

if isinstance(config_names_list, str):
    config_names_list = literal_eval(config_names_list)

next_tasks = [invoke_flow(args) for args in config_names_list]

start_load >> next_tasks >> trigger_DQF_non_standardized_workflow_salesforce_dag_3 >> end_load
