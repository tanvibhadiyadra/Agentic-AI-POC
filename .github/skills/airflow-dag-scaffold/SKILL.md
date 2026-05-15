---
name: airflow-dag-scaffold
description: >
  Scaffolds new MWAA Airflow DAGs for datalake-airflow-jobs following Invitation Homes
  orchestration standards, PR checklist, and existing DAG patterns. Use when creating
  a new pipeline, workflow, DAG initiative, Snowflake ingestion job, Glue orchestration,
  or scaffolding code structure for a new data engineering initiative. Do not use for
  dbt model SQL, Snowflake DDL-only changes, or archived_dags migration without explicit request.
---

# Airflow DAG Scaffold

## When this skill applies

Use for new or substantially new DAG work in `DAG/`:

- Daily/incremental ETL orchestration
- Glue + Snowflake pipelines
- Batch/dbt/trigger-DAG workflows
- New initiative folder structure and boilerplate

Delegate elsewhere:

- PR-only review → `airflow-dag-review` skill (when available)
- Editing `archived_dags/` without migration intent
- Non-Python config (`config/`, GitHub workflows only)

## Required inputs

Gather before writing code (ask if missing):

| Input | Example |
|-------|---------|
| Pipeline purpose | Daily Yardi GL load to Snowflake curated layer |
| Owner team | `data-and-analytics`, `ED-OPS`, `ED-CORP` |
| Schedule | `None` (triggered), cron, or event-driven |
| Pattern | glue-snowflake, dbt-batch, trigger-only, create_dag |
| Source / target | S3 path, Glue job names, Snowflake schema.table |
| Historical vs daily | Separate DAG if backfill logic is complex |
| Alert team | Row in `dag-owner-mappings.csv` |

## Workflow

Copy this checklist and track progress:

```
Task Progress:
- [ ] Step 1: Read references
- [ ] Step 2: Pick pattern from similar DAG
- [ ] Step 3: Scaffold DAG file
- [ ] Step 4: Register owner mapping
- [ ] Step 5: Validate structure
- [ ] Step 6: Draft PR description
```

### Step 1: Read references

Load only what you need:

- [references/dag-patterns.md](references/dag-patterns.md) — pattern selection and skeletons
- [references/orchestration-standards.md](references/orchestration-standards.md) — MWAA rules
- [references/pr-checklist.md](references/pr-checklist.md) — merge gate

Also respect repo instructions:

- `.github/instructions/copilot-instructions.md`
- `.github/instructions/airflow-dags.instructions.md`

### Step 2: Pick a reference DAG

Inspect the closest live DAG in `DAG/`:

| Pattern | Reference file |
|---------|----------------|
| Glue + Snowflake | `DAG/edw-datalake-yardi-daily-etl-load.py` |
| TaskGroup / dbt / triggers | `DAG/lpm_workflow.py` |
| `create_dag` helper | `DAG/custom/common/create_dag.py` |
| Alert wiring | `example-dag/alert_example.py` |

Mirror import style, callback wiring, and task dependency style from the reference.

### Step 3: Scaffold the DAG file

Create under `DAG/` with filename `[a-z0-9_]+.py`.

Minimum requirements:

- `default_args` with `owner`, `start_date` (pendulum + timezone), `provide_context: True`, retries
- `DAG(...)` with `max_active_runs=1`, `catchup=False`, `on_failure_callback=email_alert`, `on_success_callback=email_on_success`
- Business logic inside functions, invoked by operators — not at module top level
- Reuse `DAG/custom/common/` modules; do not duplicate boilerplate
- `tags` list for Airflow UI filtering

### Step 4: Register owner mapping

Append a row to `DAG/custom/common/dag-owner-mappings.csv` using the exact `dag_id` string and an email list consistent with sibling DAGs for the same team.

### Step 5: Validate

Run after creating or editing the file:

```bash
python .github/skills/airflow-dag-scaffold/scripts/validate_dag_structure.py DAG/<filename>.py
```

If CI top-level code check is available locally:

```bash
python .github/workflows/workflow_scripts/analyze_top_level_code.py DAG/<filename>.py
```

Fix all FAIL results before presenting the change.

### Step 6: Draft PR description

Use the template in [references/pr-checklist.md](references/pr-checklist.md). Include checklist status for all 16 PR template items.

## Output format

Present to the user:

1. **Files created/changed** (paths)
2. **Pattern used** and why
3. **Validation results** (pass/fail)
4. **PR description** (ready to paste)
5. **Open questions** (schedule, Glue job names, Snowflake objects not yet confirmed)

## Anti-patterns (block these)

- Hardcoded credentials, env URLs, or warehouse names
- INSERT-based Snowflake ingestion loops instead of COPY
- `max_active_runs` > 1 without documented justification
- Copy-pasting 50+ lines from another DAG instead of extracting to `custom/common`
- Skipping `dag-owner-mappings.csv` for new DAG ids
