from airflow import DAG
from airflow.operators.python_operator import PythonOperator
import airflow.utils.dates
from custom.common.snowflake_audit import snowflake_audit
from custom.common.snowflake_utility import SnowflakeCursor
from datetime import timedelta
from custom.common.email_alert import email_alert
import boto3
import logging
from airflow.models import Variable
from datetime import datetime
from airflow.operators.python import BranchPythonOperator
from airflow.sensors.time_delta import TimeDeltaSensor


default_args = {'owner': "data-and-analytics",
                'depends_on_past': False,
                'start_date': airflow.utils.dates.days_ago(1),
                'provide_context': True,
                'retries': 0,
                'email': 'enterprisedatatechnology@invitationhomes.com',
                'email_on_failure': True}

dag = DAG('listing_snapshot_workflow',
          default_args=default_args,
          catchup=False,
          schedule_interval='0 10 * * *',
          max_active_runs=1,
          dagrun_timeout=timedelta(hours=4),
          on_failure_callback=email_alert)


def check_saturday():
    return 'saturday_wait' if datetime.now().weekday() == 5 else 'listing_snapshot_task'


def get_listing_snapshot_info(ssm_client):
    logging.info('Getting env info')
    env_value = Variable.get("env")
    snf_acc_param = ssm_client.get_parameter(Name='/users/snowflake/account',
                                             WithDecryption=True)
    snf_acc_value = snf_acc_param.get('Parameter').get('Value')
    snf_user_param = ssm_client.get_parameter(Name='/users/snowflake/account/user',
                                              WithDecryption=True)
    snf_user_value = snf_user_param.get('Parameter').get('Value')
    snf_key_param = ssm_client.get_parameter(Name='/users/snowflake/account/password',
                                             WithDecryption=True)
    snf_key_value = snf_key_param.get('Parameter').get('Value')
    env_var = {'env': env_value, 'snf_account': snf_acc_value,
               'snf_user': snf_user_value, 'snf_key': snf_key_value}
    env_var['warehouse'] = 'AWS_WH'
    env_var['schema'] = 'INVH_SALESFORCE'
    if (env_value == 'qa'):
        env_var['database_tz'] = 'QA_TZ'
        env_var['database_rz'] = 'QA_RZ'
    elif (env_value == 'prod'):
        env_var['database_tz'] = 'PROD_TZ'
        env_var['database_rz'] = 'PROD_RZ'
    else:
        env_var['database_tz'] = 'DEV_TZ'
        env_var['database_rz'] = 'DEV_RZ'
    return env_var


def get_params_value():
    session = boto3.session.Session()
    client = session.client('ssm', region_name='us-east-1')
    sf_secret = get_listing_snapshot_info(client)
    params = {'snowflake_user': sf_secret['snf_user'],
              'password': sf_secret['snf_key'],
              'account': sf_secret['snf_account'],
              'warehouse': sf_secret['warehouse'],
              'database': sf_secret['database_tz'],
              'schema': sf_secret['schema'],
              'snowflake_role': 'sysadmin'}
    # env = sf_secret['env']
    return sf_secret, params


def load_listing_snapshot_data_to_snowflake():
    logging.info('Loading Listing snapshot daily')
    s = snowflake_audit()
    try:
        task_id = 'listing_snapshot_task'
        sf_secret, params = get_params_value()
        snowflake_cur = SnowflakeCursor(params)
        s.start_audit(snowflake_cur, 'LISTING_SNAPSHOT',
                      sf_secret['schema'], dag.dag_id, task_id)
        snowflake_cur.execute("""delete from {db_tz}.{sch}.LISTING_SNAPSHOT
                              where to_date(SNAPSHOT_DATETIME) =
                              to_date(current_timestamp());""".format(db_tz=sf_secret['database_tz'],
                                                                      sch=sf_secret['schema'])
                              )
        snowflake_cur.execute("""Insert into {db_tz}.{sch}.LISTING_SNAPSHOT
                              select CURRENT_TIMESTAMP() AS SNAPSHOT_DATETIME,
                              id AS LISTING_ID, yardi_property_code__c AS
                              YARDI_PROPERTY_CODE, status__c AS STATUS,
                              internal_syndication_date__c AS
                              INTERNAL_SYNDICATION_DATE,
                              external_syndication_date__c AS
                              EXTERNAL_SYNDICATION_DATE,
                              yrr_move_out_date__c AS YRR_MOVE_OUT_DATE,
                              make_ready_date__c AS MAKE_READY_DATE,
                              yrr_current_tenant_status__c AS
                              YRR_CURRENT_TENANT_STATUS,
                              yrr_current_unit_status__c AS
                              YRR_CURRENT_UNIT_STATUS,
                              actual_move_out_date__c AS ACTUAL_MOVE_OUT_DATE,
                              market_rent__c AS MARKET_RENT,
                              previous_total_rent__c AS PREVIOUS_TOTAL_RENT,
                              rent_uw__c AS RENT_UW,
                              initial_market_asking_rent__c AS
                              INITIAL_MARKET_ASKING_RENT,
                              market_asking_rent_prior_value__c AS
                              MARKET_ASKING_RENT_PRIOR_VALUE,
                              promotion__c AS PROMOTION,
                              promotion_start_date__c AS PROMOTION_START_DATE,
                              promotion_end_date__c AS PROMOTION_END_DATE,
                              last_rent_adjustment_date__c AS
                              LAST_RENT_ADJUSTMENT_DATE,
                              stepdown_amount_reviewed__c AS
                              STEPDOWN_AMOUNT_REVIEWED,
                              next_stepdown_amount_year_2__c AS
                              NEXT_STEPDOWN_AMOUNT_YEAR_2,
                              accepted_stepdown_rate__c AS
                              ACCEPTED_STEPDOWN_RATE,
                              cma_rent__c AS CMA_RENT,
                              asset_review_status__c AS ASSET_REVIEW_STATUS,
                              asset_review_type__c AS ASSET_REVIEW_TYPE,
                              arv_cma_rent__c AS ARV_CMA_RENT,
                              revex_ve_premium__c AS REVEX_VE_PREMIUM,
                              rehab_stage__c AS REHAB_STAGE,
                              est_rehab_complete_date__c AS
                              EST_REHAB_COMPLETE_DATE,
                              rehab_type__c AS REHAB_TYPE,
                              dom__c AS DOM, of_net_leads__c AS
                              PRIMARY_LEADS__C,
                              secondary_leads__c AS SECONDARY_LEADS,
                              total_apps__c AS TOTAL_APPS,
                              total_leads__c AS TOTAL_LEADS,
                              of_net_leads__c AS NUM_OF_NET_LEADS,
                              total_showings_c__c AS TOTAL_SHOWINGS,
                              of_net_showings__c AS NUM_OF_NET_SHOWINGS,
                              of_net_leads_last_10_days__c AS
                              NUM_OF_NET_LEADS_LAST_10_DAYS,
                              apps_primary_last_10_days__c AS
                              APPS_PRIMARY_LAST_10_DAYS,
                              leads_sent_to_agent_last_10_days__c AS
                              LEADS_SENT_TO_AGENT_LAST_10_DAYS,
                              showings_last_10_days__c AS
                              SHOWINGS_LAST_10_DAYS__C,
                              of_net_showings_last_10_days__c AS
                              NUM_OF_NET_SHOWINGS_LAST_10_DAYS__C
                              from {db_rz}.{sch}.LISTING__C""".format(db_rz=sf_secret['database_rz'],
                                                                      db_tz=sf_secret['database_tz'],
                                                                      sch=sf_secret['schema'])
                              )
        res = snowflake_cur.fetchall()
        s.end_success_audit(res)
        snowflake_cur.close()

    except Exception as err:
        logging.info(err)
        s.end_failure_audit(err)
        raise (err)


check_saturday_task = BranchPythonOperator(
    task_id='check_saturday',
    python_callable=check_saturday,
    dag=dag
)

saturday_wait = TimeDeltaSensor(
    task_id='saturday_wait',
    delta=timedelta(hours=3),
    mode='reschedule',
    dag=dag
)

listing_snapshot_task = PythonOperator(task_id='listing_snapshot_task',
                                       python_callable=load_listing_snapshot_data_to_snowflake,
                                       dag=dag,
                                       execution_timeout=timedelta(hours=2),
                                       on_failure_callback=email_alert,
                                       trigger_rule='none_failed_min_one_success'
                                       )

check_saturday_task >> saturday_wait >> listing_snapshot_task
check_saturday_task >> listing_snapshot_task
