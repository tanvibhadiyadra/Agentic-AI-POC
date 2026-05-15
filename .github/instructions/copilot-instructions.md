---
applyTo: '**'
---

# datalake-airflow-jobs

> Also available at `.github/copilot-instructions.md` (root entry point for tools that only read that path).

Apache Airflow DAG repository for Invitation Homes Enterprise Data. DAGs orchestrate Snowflake datalake loads, AWS Glue jobs, dbt runs, and monitoring workflows. Deployed to AWS MWAA via GitHub Actions (S3 sync on PR merge).

## Repository layout

| Path | Purpose |
|------|---------|
| `DAG/` | Active Airflow DAG Python files |
| `DAG/custom/common/` | Shared utilities: email alerts, Snowflake, SSM, audit, batch, `create_dag` |
| `DAG/custom/operator/` | Custom operators (e.g. dbt) |
| `example-dag/` | Reference examples (email alerts, operators) |
| `archived_dags/` | Retired DAGs — do not copy patterns without confirming they are still supported |
| `config/` | Airflow config, requirements, Datadog |
| `.github/workflows/` | CI: pylint, top-level code, file naming, Jira, MWAA sync |
| `Documents/` | Enterprise data standards (orchestration, modeling, governance) |

## Tech stack

- Apache Airflow 2.x on AWS MWAA
- Python 3.x DAGs
- Snowflake (COPY for ingestion — preferred over INSERT)
- AWS Glue, S3, SSM Parameter Store
- Datadog for log monitoring
- pendulum for timezones (`America/Chicago` is common)

## Git and PR conventions

- Branch: `{board}-jira-key-short-description`
- Commit: `type - summary` with `jira: BOARD-123` in body
- PR title: `BOARD-123 description`
- Complete `.github/pull_request_template.md` checklist on every DAG PR
- Flake8/pylint enforced in CI

## Agent behavior

- Read existing similar DAGs in `DAG/` before creating new ones
- Reuse `DAG/custom/common/` modules — do not duplicate boilerplate
- Prefer small focused functions (≤20 lines per team standard)
- Do not hardcode credentials, env-specific URLs, or secrets
- Non-sensitive config: Airflow Variables; secrets: SSM via `custom.common.ssm_client`
- When unsure about orchestration rules, follow `Documents/Data Pipeline Orchestration and Monitoring.doc`

## Related Copilot assets

- `.github/instructions/airflow-dags.instructions.md` — DAG-specific rules
- `.github/skills/airflow-dag-scaffold/` — scaffold new pipelines
- `.github/skills/airflow-dag-review/` — PR review against checklist
- `.github/agents/` — staged workflow: `dag-planner` → `dag-implementer` → `dag-reviewer`
- `.github/prompts/` — slash entry points (`scaffold-new-dag`, `review-dag-pr`)
- **PR automation:** `.github/workflows/dag_standards_validation.yml` — posts **PR DAG analysis** sticky comment on each PR
- **Local pre-PR:** `scripts/review-dag.ps1` / `scripts/review-dag.sh` — see `Documents/Copilot-Automation-Guide.md`
