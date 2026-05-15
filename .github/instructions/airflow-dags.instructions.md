---
applyTo: 'DAG/**/*.py'
---

# Airflow DAG coding standards

These rules apply when creating or editing files under `DAG/`.

## DAG structure

Allowed at module top level:

- imports
- `default_args` dict
- `dag = DAG(...)` definition
- task/operator instantiation
- task dependency wiring (`>>`, `<<`, lists)

Not allowed at top level:

- API calls, S3/Glue/Snowflake execution, heavy computation
- business logic — wrap in functions and call from `PythonOperator` callables

CI validates top-level code via `.github/workflows/workflow_scripts/analyze_top_level_code.py`.

## Required DAG defaults

```python
default_args = {
    'owner': '<team>',           # required
    'start_date': pendulum.datetime(..., tz='America/Chicago'),
    'provide_context': True,     # required for email callbacks
    'retries': <n>,              # enable retries (team standard)
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    '<dag-id>',                  # kebab-case, matches file naming intent
    default_args=default_args,
    catchup=False,
    max_active_runs=1,           # unless parallel ingestion is explicitly required
    on_failure_callback=email_alert,
    on_success_callback=email_on_success,
    tags=['<domain>'],
)
```

Import callbacks from `custom.common.email_alert`.

For new workflows, consider `custom.common.create_dag.create_dag()` which appends `-workflow` to the id and sets `on_failure_callback`.

## Orchestration rules (MWAA)

- Define clear task dependencies; use `TaskGroup` for logical grouping on large DAGs
- Tasks must be idempotent — safe to retry without duplicate data
- `max_active_runs=1` — next run must not start while current run is active
- Use parameterization (`params`, `dag_run.conf`, Airflow Variables) instead of hardcoded paths
- Historical vs daily loads: prefer separate DAGs when historical logic would complicate the regular DAG
- Register DAG owners in `DAG/custom/common/dag-owner-mappings.csv` for alert routing

## Data ingestion

- Snowflake loads: use COPY command via `SnowflakeCursor` / `custom.common.snowflake_utility`
- Track jobs in `ETL_JOB_STATUS` via `custom.common.etl_job` where applicable
- S3 ↔ Snowflake: use storage integration — avoid embedding AWS access keys
- Sensitive values in SSM; static non-sensitive values in Airflow Admin Variables

## File naming

DAG Python files: lowercase letters, numbers, underscores only (`[a-z0-9_]*.py`). CI enforces this in `file_name_validation.sh`.

## Reference DAGs

| Pattern | Example |
|---------|---------|
| Glue + Snowflake ETL | `DAG/edw-datalake-yardi-daily-etl-load.py` |
| Modular / TaskGroup / batch | `DAG/lpm_workflow.py` |
| Email alert wiring | `example-dag/alert_example.py` |
| `create_dag` helper | `DAG/custom/common/create_dag.py` |

## Modularity checklist

- No repeated code blocks — extract to `DAG/custom/common/` with parameters
- Functions documented with comments for non-obvious logic
- Specific exception handling (not bare `except Exception` without purpose)
- Remove unused imports
- Cyclomatic complexity: avoid nesting deeper than 3 levels

## Before opening a PR

1. Run pylint/flake8 mentally against changed files
2. Confirm audit/email imports if CI requires them for the file type
3. Fill `.github/pull_request_template.md`
4. Verify `dag-owner-mappings.csv` if new DAG id
