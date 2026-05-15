**Introduction:**
This repository is used to maintain Airflow DAG workflows needed to load data into Snowflake Datalake    along with Audit framework integration.Github actions are used to deploy the changes.
   
Data is loaded into snowflake by two ways here

  **#bulk load using copy command**
  
  Create SnowflakeCursor() with params required to connect to snowflake schema like; snowflake_username,password,account,database,schemaName etc
  
   ![code_snippet_snowflake](doc/readme_airflow_1.PNG)
   
  Start etl job run with snowflake cursor and other required parameters 
  
   ![code_snippet_snowflake](doc/readme_airflow_2.PNG)
   
  **#Using Snowflake connector and insert command**
   Create snowflake connection using snowflake connector module and then execute cursor using that connection. Following is the sample code for same
   
   ![code_snippet_snowflake](doc/readme_airflow_3.PNG)
    
  Inorder to track audit for data loaded into snowflake ETL_JOB_STATUS table is used which has number of records parsed    
**#Audit Framework** 

   ```
   CREATE TABLE ETL_JOB_STATUS (
    JOB_ID NUMBER NOT NULL PRIMARY KEY
        COMMENT 'Unique job id.',
    JOB_START_TS TIMESTAMP_LTZ(3) NOT NULL
        COMMENT 'Timestamp when the job started.',
    JOB_END_TS TIMESTAMP_LTZ(3)
        COMMENT 'Timestamp when the job finished.',
    SCHEMA_NAME VARCHAR(50) NOT NULL
        COMMENT 'Job target table schema name.',
    TABLE_NAME VARCHAR(50) NOT NULL
        COMMENT 'Job target table name.',
    JOB_TYPE VARCHAR(20) NOT NULL
        COMMENT 'Job type, such as INGESTION, DATAMART, ANALYTICS, etc.',
    DATA_FILE_URL VARCHAR(150)
        COMMENT 'URL of the source data file for the job (typically INGESTION job).',
    DAG_ID VARCHAR(100) NOT NULL
        COMMENT 'Id of the Airflow DAG responsible for running the job.',
    DAG_RUN_EXEC_DATE DATE NOT NULL
        COMMENT 'Airflow DAG execution date.',
    JOB_STATUS VARCHAR(20) NOT NULL
        COMMENT 'Job status, such as RUNNING, SUCCESS, FAILURE.',
    RECS_PARSED NUMBER NOT NULL
        COMMENT 'Number of records parsed by the job, 0 if not relevant.',
    RECS_STAGED NUMBER NOT NULL
        COMMENT 'Number of records staged by the job, 0 if not relevant.',
    RECS_INSERTED NUMBER NOT NULL
        COMMENT 'Number of records inserted by the job into the target table.',
    RECS_UPDATED NUMBER NOT NULL
        COMMENT 'Number of records updated by the job in the target table.',
    RECS_DELETED NUMBER NOT NULL
        COMMENT 'Number of records deleted by the job from the target table.',
    FAILURE_REASON VARCHAR(1024)
        COMMENT 'Failure reason description for a FAILED job.'
)
    COMMENT = 'ETL job status.'
;
    
   ```

In `dags/custom/common/etl_job.py ` which receives `snowflake connection cursor`, `table`, `schema` ,`dag_id` and `sql_statement`as paramaters.
the etl job will update the `ETL_JOB_STATUS` table recs_inserted,recs_updated,recs_parsed (copy), recs_deleted for each sql statement. 

Here is one example of the dag : `dags/etl_dag/audit-basic-dag.py` to show the function of update, insert, copy, error sql user cases in audit framewrok

![audit_test_dag](doc/audit_test_dag.png)

In audit table, it shows following: 

![audit_test_result](doc/result.png)

**How to deploy to airflow:** copy everything under the `dags` folder to airflow s3 location `dags` folder. 
Github actions are used for deployments, in github action yml files are created to copy dag to S3 on pull request event and environment. For example on pull request and dev as environment corresponding deployment action will be triggered.

![code_snippet_snowflake](doc/readme_airflow_4.PNG)

**How Jira lint work:** 

On raising pull request the `jira validations` github action will be triggered, which do check the commit messages, branch name, pull request title.

Commiting standards that we follow: 

Commit Summary: `Type of commit - summary on commit`

Commit Description: `jira: Abbrevation of board name-jira issue key`

Branch name: `abbreviation of board name-jira issue key-branch name`

Pull request title: `abbreviation of board name-jira issue key pull request title`

For example, as the commit dont have Jira issue key, the following error is raised
![code_snippet_jiralint_failure](doc/readme_jiralint_failure_snippet.png)

**How pylint work:** 

On raising pull request the `pylint validation` github action will be triggered. Using git commands newly created or modified python files are fetched and stored in a list.
Each python file in the list will be validated on flake8 standards.

Coding standards that we follow: [Flake8 rules](https://www.flake8rules.com/ "Flake8 rules")

If the code is not on flake8 standards, pylint validation fails and provides the reason for failure in the python file.

![code_snippet_pylint_failure](doc/readme_pylint_failure_snippet.png)

**How Audit and Email lint work:** 

On raising pull request the `audit and email lint validation` github action will be triggered. Using git commands newly created or modified python files are fetched and stored in a list.
Each python file in the list will be verified whether the file is having the import statements of Audit and Email alert modules in it

If any python files is not integrated with audit or email modules the following errors will be thrown `Audit Module is not imported in file_name` or `Email Notification not implemented in file_name`.

![code_snippet_auditandemaillint_failure](doc/readme_emaillint_failure_snippet.png)