""" sample input variable
restorefile_config = {
    "restore_file_details": {
        "restore_s3_bucket_name": "your-bucket-name",
        "restore_folder_path": "your-folder",
        "restore_file_path": "sample.sql", //null , to restrore all files in folder
        "restore_file_patterns": "*.sql,*.csv" //multiple files can be given here (list of files with , seperated)
        "restore_file_version" : "version_id"
    },
    "restore_request": {
        "Days": 1,
        "GlacierJobParameters": { "Tier": "Standard" }
    }
}
"""
import logging
import re
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
import airflow.utils.dates
import boto3
from custom.common.email_alert import email_alert


def fetch_variables():
    """Fetch and parse Airflow variables from restorefile_config."""
    try:
        restorefile_config = Variable.get("restorefile_config", deserialize_json=True)
        restore_file_details = restorefile_config.get("restore_file_details", {})
        restore_request = restorefile_config.get("restore_request", {})

        s3_bucket_name = restore_file_details.get("restore_s3_bucket_name", "").strip()
        folder_path = restore_file_details.get("restore_folder_path", None)
        file_path = restore_file_details.get("restore_file_path", None)
        file_patterns = restore_file_details.get("restore_file_patterns", None)
        object_version = restore_file_details.get("restore_file_version", None)

        if folder_path:
            folder_path = folder_path.strip()
        if file_path:
            file_path = file_path.strip()
        if file_patterns:
            file_patterns = file_patterns.strip()
        if object_version:
            object_version = object_version.strip()

        return s3_bucket_name, folder_path, file_path, file_patterns, object_version, restore_request

    except Exception as e:
        logging.error(f"Error fetching Airflow variables: {str(e)}")
        raise


def restore_s3_objects():
    """Initiate S3 Glacier retrieval for single or multiple objects."""
    s3 = boto3.client("s3")
    s3_bucket_name, folder_path, file_path, file_patterns, object_version, restore_request = fetch_variables()

    try:
        if file_path:
            # Restore a single file with optional version
            logging.info(f"Processing single file: {file_path}")
            key = f"{folder_path}/{file_path}" if folder_path else file_path
            restore_params = {"Bucket": s3_bucket_name, "Key": key, "RestoreRequest": restore_request}

            if object_version:
                restore_params["VersionId"] = object_version

            response = s3.restore_object(**restore_params)

            if response['ResponseMetadata']['HTTPStatusCode'] == 202:
                logging.info(f"Restore request successfully initiated for: {key}")
            else:
                logging.error(f"Failed to initiate restore for {key}, Status Code: {response['ResponseMetadata']['HTTPStatusCode']}")

        else:
            # Restore multiple files from the folder, skipping non-Glacier objects
            response = s3.list_objects_v2(Bucket=s3_bucket_name, Prefix=folder_path)

            if "Contents" not in response:
                logging.error("No files found in the specified folder.")
                return

            for obj in response["Contents"]:
                key = obj["Key"]

                # Skip directories
                if key.endswith("/"):
                    logging.info(f"Skipping directory: {key}")
                    continue

                file_name = key.split("/")[-1]
                logging.info(f"Processing file: {file_name}")

                # Check storage class and skip non-Glacier objects
                head_response = s3.head_object(Bucket=s3_bucket_name, Key=key)
                storage_class = head_response.get("StorageClass", "STANDARD")

                if storage_class not in ["GLACIER", "DEEP_ARCHIVE"]:
                    logging.info(f"Skipping non-Glacier file: {file_name} (Storage Class: {storage_class})")
                    continue

                # Match file patterns if provided
                if file_patterns:
                    patterns = file_patterns.split(",")
                    if not any(re.match(p.replace("*", ".*"), file_name) for p in patterns):
                        logging.info(f"Skipping file {file_name} as it does not match patterns {file_patterns}")
                        continue

                file_response = s3.restore_object(Bucket=s3_bucket_name, Key=key, RestoreRequest=restore_request)

                if file_response['ResponseMetadata']['HTTPStatusCode'] == 202:
                    logging.info(f"Restore request successfully initiated for: {key}")
                else:
                    logging.error(f"Failed to initiate restore for {key}, Status Code: {file_response['ResponseMetadata']['HTTPStatusCode']}")

    except Exception as e:
        logging.error(f"Error initiating restore: {str(e)}")
        raise


# Define the DAG
default_args = {
    "owner": "data-and-analytics",
    'start_date': airflow.utils.dates.days_ago(1),
    'retries': 1,
}

dag = DAG(
    "s3-archive-retrieval",
    default_args=default_args,
    description="Retrieve files from S3 Glacier Flexible Retrieval",
    schedule_interval=None,
    on_failure_callback=email_alert
)

retrieve_files = PythonOperator(
    task_id="initiate_s3_retrieval",
    python_callable=restore_s3_objects,
    dag=dag,
)

retrieve_files
