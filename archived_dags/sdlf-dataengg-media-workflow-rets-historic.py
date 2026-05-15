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
rets_job_name = f"sdlf-dataengg-rets-media-metadata-hist-{env}-invh"


dag = DAG(
    'sdlf-dataengg-rets-historical-media-workflow-all',
    default_args=default_args,
    catchup=False,
    on_failure_callback=email_alert
)

start = DummyOperator(task_id='Begin_execution',  dag=dag)

end = DummyOperator(task_id='stop_execution',  dag=dag)


sdlf_glue_task_media_metadata_rdrh = GlueJobOperator(
    task_id='sdlf_glue_task_media_metadata_rdrh',
    job_name=rets_job_name,
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":
                 f"invh_sdlf_{env}_dataengg_curated_db",
                 "--p_media_bucket_name":
                 f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
                 "--p_media_key": 'unstructured/images/dataengg/rdr/',
                 "--p_media_metadata_table": 'rdr_media_metadata',
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database":
                 f"invh_sdlf_{env}_dataengg_transformed_db",
                 "--p_transformed_output_bucket":
                 f"aws-datalake-transformed-{env}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":
                 'structured/dataengg/rdr_media_metadata/',
                 "--p_transformed_table": 'rdr',
                 "--p_override_extract_partition": 'N',
                 "--p_override_extract_partition_value": 'NA',
                 "--p_target_extract_column": 'ModificationTimestamp'},
    dag=dag,
    on_failure_callback=email_alert)

sdlf_glue_task_media_metadata_rdsh = GlueJobOperator(
    task_id='sdlf_glue_task_media_metadata_rdsh',
    job_name=rets_job_name,
    script_args={"job-bookmark-option": 'job-bookmark-disable',
                 "enable-metrics": 'True',
                 "enable-glue-datacatalog": 'True',
                 "--p_curated_database":
                 f"invh_sdlf_{env}_dataengg_curated_db",
                 "--p_media_bucket_name":
                 f"aws-datalake-raw-{env}-us-east-1-{account_id}-invh",
                 "--p_media_key": 'unstructured/images/dataengg/rds/',
                 "--p_media_metadata_table": 'rds_media_metadata',
                 "--p_target_partition_column": 'as_of_date_hr',
                 "--p_transformed_database":
                 f"invh_sdlf_{env}_dataengg_transformed_db",
                 "--p_transformed_output_bucket":
                 f"aws-datalake-transformed-{env}-us-east-1-{account_id}-invh",
                 "--p_transformed_output_prefix":
                 'structured/dataengg/rds_media_metadata/',
                 "--p_transformed_table": 'rds',
                 "--p_override_extract_partition": 'N',
                 "--p_override_extract_partition_value": 'NA',
                 "--p_target_extract_column": 'ModificationTimestamp'},
    dag=dag,
    on_failure_callback=email_alert)

# start>>[sdlf_glue_job_task_madr>>invoke_lambda_madr,sdlf_glue_job_task_mads>>invoke_lambda_mads,sdlf_glue_job_task_mmdr>>invoke_lambda_mmdr,sdlf_glue_job_task_mmds>>invoke_lambda_mmds,sdlf_glue_job_task_mpdr>>invoke_lambda_mpdr,sdlf_glue_job_task_mpds>>invoke_lambda_mpds,sdlf_glue_job_task_mfds>>invoke_lambda_mfds,sdlf_glue_job_task_mfdr>>invoke_lambda_mfdr]>>end
start >> sdlf_glue_task_media_metadata_rdsh
sdlf_glue_task_media_metadata_rdsh >> sdlf_glue_task_media_metadata_rdrh
sdlf_glue_task_media_metadata_rdrh >> end
