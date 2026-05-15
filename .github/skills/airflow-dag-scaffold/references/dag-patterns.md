# DAG patterns in this repository

Use the closest existing pattern before inventing a new structure.

## Pattern A: Glue + Snowflake daily ETL

**Reference:** `DAG/edw-datalake-yardi-daily-etl-load.py`

**When:** AWS Glue extract/transform, Snowflake load, S3 checks, parallel Glue jobs.

**Key imports:**
```python
from custom.common.email_alert import email_alert, email_on_success
from custom.common.snowflake_utility import SnowflakeCursor
from custom.common.snowflake_audit import snowflake_audit
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
```

**DAG skeleton:**
```python
import pendulum
from datetime import timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'data-and-analytics',
    'start_date': pendulum.datetime(2022, 3, 3, tz='America/Chicago'),
    'provide_context': True,
    'retries': 0,
    'retry_delay': timedelta(minutes=2),
    'retry_on_timeout': True,
}

dag = DAG(
    'my-source-daily-etl-load',
    default_args=default_args,
    max_active_runs=1,
    catchup=False,
    schedule_interval=None,
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    tags=['domain_tag'],
)
```

## Pattern B: Modular workflow with TaskGroup / batch / dbt

**Reference:** `DAG/lpm_workflow.py`

**When:** Multiple parallel ingest paths, batch IDs via XCom, dbt runs, downstream DAG triggers.

**Key imports:**
```python
from custom.common.batch import new_batch
from custom.operator.dbt.DBTOperator import DBTOperator
from airflow.utils.task_group import TaskGroup
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
```

**Techniques:**
- `TaskGroup` for parallel table batches
- `Variable.get()` for env-specific job names
- `TriggerDagRunOperator` for downstream DAGs
- `BranchPythonOperator` for conditional paths

## Pattern C: `create_dag` helper

**Reference:** `DAG/custom/common/create_dag.py`

**When:** Standard workflow naming (`{name}-workflow`), shared failure callback.

```python
from custom.common.create_dag import create_dag

dag = create_dag(
    dag_id='my_pipeline',       # becomes 'my-pipeline-workflow'
    schedule_interval='0 6 * * *',
    start_date=pendulum.datetime(2024, 1, 1, tz='America/Chicago'),
    default_args={'owner': 'data-and-analytics'},
    description='...',
    params={},
    concurrency=10,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    catchup=False,
)
```

## Pattern D: Minimal alert example

**Reference:** `example-dag/alert_example.py`

**When:** Learning email callback wiring or minimal DAG structure.

## File naming

- Python file: `my_new_pipeline.py` (lowercase, underscores)
- DAG id: often kebab-case matching purpose, e.g. `lpm-workflow`, `edw-datalake-yardi-daily-etl-load`
- `create_dag()` lowercases and replaces `_` with `-`, then appends `-workflow`

## Owner registration

Add a row to `DAG/custom/common/dag-owner-mappings.csv`:

```csv
my-dag-id,ED-OPS,"ED-OPS@invitationhomes.com,ED-Core@invitationhomes.com,event-50h41086@dtdg.co"
```

Match team distribution lists already used for similar DAGs.

## Choosing a pattern

| Need | Pattern |
|------|---------|
| Glue jobs + Snowflake COPY | A |
| dbt + batches + trigger child DAGs | B |
| Simple scheduled workflow | C |
| Email/callback reference only | D |
