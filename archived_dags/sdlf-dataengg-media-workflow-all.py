from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
import airflow.utils.dates
import boto3
from airflow.operators.dummy_operator import DummyOperator
from custom.common.email_alert import email_alert

default_args = {
    'owner': 'data-and-analytics',
    'depends_on_past': False,
    'start_date': airflow.utils.dates.days_ago(1),
    'provide_context': True,
    'retries': 0
}

session = boto3.session.Session()
ssm_client = boto3.client('ssm', region_name='us-east-1')
env_param = ssm_client.get_parameter(Name='env', WithDecryption=True)
env = env_param.get('Parameter').get('Value')
sts_client = boto3.client('sts', region_name='us-east-1')
account_id = sts_client.get_caller_identity()["Account"]
glue_iam_role = 'sdlf-dataengg-mlspl-Ingestor-GlueJob'
sdlf_script_location = f"s3://invh-sdlf-{env}-us-east-1-{account_id} \
    -artifactory/media-jobs/"  # script location
rets_job_name = f"sdlf-dataengg-rets-media-metadata-{env}-invh"


dag = DAG(
    'sdlf-dataengg-media-workflow-all',
    default_args=default_args,
    catchup=False,
    schedule_interval='30 5 * * *',  # calling daily at 5 30 AM
    on_failure_callback=email_alert

)

start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)

sdlf_glue_job_task_media_metadata_madr = GlueJobOperator(
    task_id='sdlf_glue_job_task_media_metadata_madr',
    job_name='sdlf-dataengg-media_metadata',
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":
                 f"invh_sdlf_{env}_dataengg_curated_db",
                 "--p_media_bucket_name":
                 f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
                 "--p_media_key": 'unstructured/images/dataengg/madr/',
                 "--p_media_metadata_table": 'madr_media_metadata',
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database":
                 f"invh_sdlf_{env}_dataengg_transformed_db",
                 "--p_transformed_output_bucket":
                 f"aws-datalake-transformed-{env}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":
                 'structured/dataengg/madr_media_metadata/',
                 "--p_transformed_table": 'madr',
                 "--p_override_extract_partition": 'N',
                 "--p_override_extract_partition_value": 'NA',
                 "--p_target_extract_column":
                 'BridgeModificationTimestamp'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_task_media_metadata_mads = GlueJobOperator(
    task_id='sdlf_glue_job_task_media_metadata_mads',
    job_name='sdlf-dataengg-media_metadata',
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":
                 f"invh_sdlf_{env}_dataengg_curated_db",
                 "--p_media_bucket_name":
                 f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
                 "--p_media_key": 'unstructured/images/dataengg/mads/',
                 "--p_media_metadata_table": 'mads_media_metadata',
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database":
                 f"invh_sdlf_{env}_dataengg_transformed_db",
                 "--p_transformed_output_bucket":
                 f"aws-datalake-transformed-{env}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":
                 'structured/dataengg/mads_media_metadata/',
                 "--p_transformed_table": 'mads',
                 "--p_override_extract_partition": 'N',
                 "--p_override_extract_partition_value": 'NA',
                 "--p_target_extract_column":
                 'BridgeModificationTimestamp'},
    dag=dag,
    on_failure_callback=email_alert
)
sdlf_glue_job_task_media_metadata_mmdr = GlueJobOperator(
    task_id='sdlf_glue_job_task_media_metadata_mmdr',
    job_name='sdlf-dataengg-media_metadata',
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":
                 f"invh_sdlf_{env}_dataengg_curated_db",
                 "--p_media_bucket_name":
                 f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
                 "--p_media_key": 'unstructured/images/dataengg/mmdr/',
                 "--p_media_metadata_table": 'mmdr_media_metadata',
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database":
                 f"invh_sdlf_{env}_dataengg_transformed_db",
                 "--p_transformed_output_bucket":
                 f"aws-datalake-transformed-{env}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":
                 'structured/dataengg/mmdr_media_metadata/',
                 "--p_transformed_table": 'mmdr',
                 "--p_override_extract_partition": 'N',
                 "--p_override_extract_partition_value": 'NA',
                 "--p_target_extract_column":
                 'BridgeModificationTimestamp'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_task_media_metadata_mmds = GlueJobOperator(
    task_id='sdlf_glue_job_task_media_metadata_mmds',
    job_name='sdlf-dataengg-media_metadata',
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":
                 f"invh_sdlf_{env}_dataengg_curated_db",
                 "--p_media_bucket_name":
                 f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
                 "--p_media_key": 'unstructured/images/dataengg/mmds/',
                 "--p_media_metadata_table": 'mmds_media_metadata',
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database":
                 f"invh_sdlf_{env}_dataengg_transformed_db",
                 "--p_transformed_output_bucket":
                 f"aws-datalake-transformed-{env}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":
                 'structured/dataengg/mmds_media_metadata/',
                 "--p_transformed_table": 'mmds',
                 "--p_override_extract_partition": 'N',
                 "--p_override_extract_partition_value": 'NA',
                 "--p_target_extract_column":
                 'BridgeModificationTimestamp'},
    dag=dag
)

sdlf_glue_job_task_media_metadata_mpdr = GlueJobOperator(
    task_id='sdlf_glue_job_task_media_metadata_mpdr',
    job_name='sdlf-dataengg-media_metadata',
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":
                 f"invh_sdlf_{env}_dataengg_curated_db",
                 "--p_media_bucket_name":
                 f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
                 "--p_media_key": 'unstructured/images/dataengg/mpdr/',
                 "--p_media_metadata_table": 'mpdr_media_metadata',
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database":
                 f"invh_sdlf_{env}_dataengg_transformed_db",
                 "--p_transformed_output_bucket":
                 f"aws-datalake-transformed-{env}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":
                 'structured/dataengg/mpdr_media_metadata/',
                 "--p_transformed_table": 'mpdr',
                 "--p_override_extract_partition": 'N',
                 "--p_override_extract_partition_value": 'NA',
                 "--p_target_extract_column":
                 'BridgeModificationTimestamp'},
    dag=dag,
    on_failure_callback=email_alert
)

sdlf_glue_job_task_media_metadata_mpds = GlueJobOperator(
    task_id='sdlf_glue_job_task_media_metadata_mpds',
    job_name='sdlf-dataengg-media_metadata',
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":
                 f"invh_sdlf_{env}_dataengg_curated_db",
                 "--p_media_bucket_name":
                 f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
                 "--p_media_key": 'unstructured/images/dataengg/mpds/',
                 "--p_media_metadata_table": 'mpds_media_metadata',
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database":
                 f"invh_sdlf_{env}_dataengg_transformed_db",
                 "--p_transformed_output_bucket":
                 f"aws-datalake-transformed-{env}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":
                 'structured/dataengg/mpds_media_metadata/',
                 "--p_transformed_table": 'mpds',
                 "--p_override_extract_partition": 'N',
                 "--p_override_extract_partition_value": 'NA',
                 "--p_target_extract_column":
                 'BridgeModificationTimestamp'},
    dag=dag,
    on_failure_callback=email_alert
)


start_madr = DummyOperator(task_id='start_madr',  dag=dag)
start_mads = DummyOperator(task_id='start_mads',  dag=dag)
start_mmdr = DummyOperator(task_id='start_mmdr',  dag=dag)
start_mmds = DummyOperator(task_id='start_mmds',  dag=dag)
start_mpdr = DummyOperator(task_id='start_mpdr',  dag=dag)
start_mpds = DummyOperator(task_id='start_mpds',  dag=dag)


end_madr = DummyOperator(task_id='end_madr',  dag=dag)
end_mads = DummyOperator(task_id='end_mads',  dag=dag)
end_mmdr = DummyOperator(task_id='end_mmdr',  dag=dag)
end_mmds = DummyOperator(task_id='end_mmds',  dag=dag)
end_mpdr = DummyOperator(task_id='end_mpdr',  dag=dag)
end_mpds = DummyOperator(task_id='end_mpds',  dag=dag)


start >> [start_madr, start_mads, start_mmdr, start_mmds, start_mpdr,
          start_mpds]
start_madr >> sdlf_glue_job_task_media_metadata_madr >> end_madr
start_mads >> sdlf_glue_job_task_media_metadata_mads >> end_mads
start_mmdr >> sdlf_glue_job_task_media_metadata_mmdr >> end_mmdr
start_mmds >> sdlf_glue_job_task_media_metadata_mmds >> end_mmds
start_mpdr >> sdlf_glue_job_task_media_metadata_mpdr >> end_mpdr
start_mpds >> sdlf_glue_job_task_media_metadata_mpds >> end_mpds
[end_madr, end_mads, end_mmdr, end_mmds, end_mpdr, end_mpds] >> end
