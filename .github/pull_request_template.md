## Please review and complete the checklist below
<!-- Do not edit this PR template file -->

### 1.Top Level Code
_DAG shouldn't contain any top level code - any API calls, memory intensive tasks should be wrapped within the functions and called within Airflow tasks._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 2.Env value from Admin variabes
_Insensitive data that need not be secured within SSM can be stored in admin variables within Airflow to avoid external SSM API hits._ 
_1.Static values like environment values can be managed locally in Airflow Admin variable_
_2.Variables/Parameters whose control is restricted, should be managed with SSM_
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 3.Airflow Data Ingestion
_Data ingestion is done only in Airflow using copy command (and not INSERTs)._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 4.Data Copy process
_Storage intergation should be used to sync data between Snowflake and S3 (AWS access key shouldn't be the practice)._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 5.DAG retry
_Retries are enabled in DAG._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 6.Warehouse & Roles
_Validate appropriate Warehouse size and ensure service roles are used._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 7.Concurrency
_DAG shouldn't be configured to execute more than once at a time. unless ingestion process requires parallel runs for multiple datasets. and ensuring there's no impact on resources and data quality. Next execution of same DAG shouldn't start if current execution is in running state._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 8.Code Quality
_1.Take care of Cyclomatic Complexity, the iterations shouldn't be too nested, ideally not more than 3 levels deep._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

_2.Ensure Python code contains functions with not more than 20 lines in it._
- [ ] Yes
- [ ] No
- [ ] NA
- comment:

### 9.Modularity
_Ensure there's no Boiler Plate code across similar functionality DAGs , instead aim for modularity._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 10.No repeated code
_No repeated code blocks across the scripts. Such code should be wrapped in a function, parameterized and reused._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 11.Hardcode checks
_1.No sensitive information (like passwords, keys, tokens) is hardcoded._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

_2.No hardcoded environment values in the DDLs / DMLs, python scripts._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

_3.Variable data that changes over period should be parameterized, --path, URLs._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 12.Exception handling
_All errors are handled specificallly and not in general (Ex.:  4XX, 5XX for API calls).Ensure exceptions are handled in Python scripts if any. (and apply retries for relevant ones) Refer to the API documentation and cover all the exceptions mentioned._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 13.Unused imports
_Unused imports shouldn't be present in the code._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 14.Code comments
_There should be enough comments detailing functionality for every function, critical code lines._
- [ ] Yes
- [ ] No
- [ ] NA
- **Comment:-**

### 15.GIT Linter
_Check the GIT tests, whether all have been successful or not. Developer need to add a comment justifying the failure of a certain LINT test._
- [ ] Yes
- [ ] No
- **Comment:-**

### 16.GIT PR Description
_PR should have description of what the change is about, why is it needed, how it's gonna change the pipeline behaviour / data outcome._
- [ ] Yes
- [ ] No
- **Comment:-**