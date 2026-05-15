from airflow import DAG
from airflow.operators.dummy import DummyOperator
from datetime import timedelta
from airflow.models import Variable
from custom.common.email_alert import email_alert
import airflow.utils.dates
from custom.operator.dbt.DBTOperator import DBTOperator

default_args = {
    'owner': 'data-and-analytics',
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 1,
}

dag = DAG(
    'portfolio-cluster-workflow',
    default_args=default_args,
    catchup=False,
    schedule_interval='0 3 1 1,4,7,10 *',
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=120),
    on_failure_callback=email_alert
)


start_load = DummyOperator(
    task_id='start_load',
    dag=dag,
    on_failure_callback=email_alert
)

end_load = DummyOperator(
    task_id='end_load',
    dag=dag,
    on_failure_callback=email_alert
)

# trigger the portfolio cluster dbt run 
run_dbt_task = DBTOperator(
    task_id='cluster_dbt_job',
    job_name=f"portfolio-cluster-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=60,
    steps_override=[
        '''dbt run --select tz_portfolio_cluster.py'''
    ],
    dag=dag,
    on_failure_callback=email_alert
)

# trigger the portfolio cluster dqf run
run_dqf_task = DBTOperator(
    task_id='cluster_dqf_task',
    job_name=f"portfolio-cluster-{Variable.get('env')}-invh",
    timeout=5400,
    check_interval=60,
    steps_override=[
        '''dbt run --select non_standardized_dqf.py --vars '{"non_standardized_dqf_config_name": "transform_portfolio_cluster.json"}' '''],
    dag=dag,
    on_failure_callback=email_alert
)

start_load >> run_dbt_task >> run_dqf_task >> end_load
