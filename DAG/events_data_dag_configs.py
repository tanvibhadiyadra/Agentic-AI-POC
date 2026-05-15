dag_configs = [
    {
        "dag_id": "plaid-service-workflow",
        "schedule": "0 12 * * *",
        "source": "plaid",
        "s3-folder": "plaid-service",
        "stage": "STG_PLAID_INCOME_DATA",
        "file_format": "PLAID_JSON_FORMAT",
        "process_current_day": False,
        "cz_dag_id": "cz-plaid-idv",
        "rz_schema_name": "PLAID"
    },
    {
        "dag_id": "smart-rent-workflow",
        "schedule": "0 0,4,8,12,16,20 * * *",
        "source": "smart_rent",
        "s3-folder": "smartrent-service",
        "stage": "STG_SMART_RENT_DATA",
        "file_format": "SMART_RENT_JSON_FORMAT",
        "process_current_day": True,
        "rz_schema_name": "SMART_RENT"
    },
    {
        "dag_id": "leasing-application-workflow",
        "schedule": "0 13 * * *",
        "source": "leasing_application",
        "s3-folder": "leasing-application-service",
        "stage": "STG_LEASING_APPLICATION_DATA",
        "file_format": "LEASING_APPLICATION_JSON_FORMAT",
        "process_current_day": False,
        "rz_schema_name": "LEASING_APPLICATION"
    },
    {
        "dag_id": "otm-workflow",
        "schedule": "0 13 * * *",
        "source": "otm",
        "s3-folder": "yardi-service",
        "stage": "STG_OTM_DATA",
        "file_format": "OTM_FILE_FORMAT",
        "process_current_day": False,
        "upstream_dag_id": "leasing-application-workflow",
        "rz_schema_name": "OTM"
    },
    {
        "dag_id": "atlas-workflow",
        "schedule": "0 11 * * *",
        "source": "atlas",
        "s3-folder": "atlas",
        "stage": "STG_ATLAS_DATA",
        "file_format": "ATLAS_FILE_FORMAT",
        "process_current_day": False,
        "rz_schema_name": "ATLAS"
    },
    {
        "dag_id": "self-show-workflow",
        "schedule": "0 11 * * *",
        "source": "self_show",
        "s3-folder": "self-show",
        "stage": "STG_SELF_SHOW_DATA",
        "file_format": "SELF_SHOW_FILE_FORMAT",
        "process_current_day": False,
        "upstream_dag_id": "atlas-workflow",
        "rz_schema_name": "SELF_SHOW"
    },
    {
        "dag_id": "application-step-workflow",
        "schedule": "0 10 * * *",
        "source": "application_step",
        "s3-folder": "salesforce",
        "stage": "STG_APPLICATION_STEP_DATA",
        "file_format": "APPLICATION_STEP_JSON_FORMAT",
        "process_current_day": False,
        "rz_schema_name": "LEASING_APPLICATION"
    },
    {
        "dag_id": "crm-workflow",
        "schedule": "0 8 * * *",
        "source": "crm",
        "s3-folder": "salesforce",
        "stage": "STG_INVH_SALESFORCE",
        "file_format": "INVH_SALESFORCE_JSON_FORMAT",
        "process_current_day": False,
        "rz_schema_name": "INVH_SALESFORCE"
    }
]
