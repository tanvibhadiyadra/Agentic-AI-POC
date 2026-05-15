---
applyTo: '**'
---

# datalake-airflow-jobs (Copilot entry point)

This repository orchestrates **MWAA Airflow** DAGs for Invitation Homes Enterprise Data (Snowflake datalake, Glue, dbt, monitoring).

Full project context lives in dedicated instruction files — Copilot loads them together with this file:

| Topic | Location |
|-------|----------|
| Project overview, git/PR rules, stack | [.github/instructions/copilot-instructions.md](instructions/copilot-instructions.md) |
| DAG coding standards (`DAG/**/*.py`) | [.github/instructions/airflow-dags.instructions.md](instructions/airflow-dags.instructions.md) |

## Copilot customization map

| Need | Use |
|------|-----|
| Plan a new pipeline (no code) | Agent: `dag-planner` in [.github/agents/](agents/) |
| Implement / scaffold a DAG | Agent: `dag-implementer` + skill `airflow-dag-scaffold` |
| Pre-PR DAG review | Agent: `dag-reviewer` + skill `airflow-dag-review` |
| Slash workflows | [.github/prompts/](prompts/) (`scaffold-new-dag`, `review-dag-pr`) |
| Orchestration & PR standards | [.github/skills/airflow-dag-scaffold/references/](skills/airflow-dag-scaffold/references/) |

## Quick rules

- Active DAGs: `DAG/` · Shared code: `DAG/custom/common/`
- `max_active_runs=1`, `email_alert` / `email_on_success`, no top-level executable code
- Snowflake ingestion via COPY; secrets in SSM; PR checklist: `.github/pull_request_template.md`
- Enterprise standards: `Documents/Data Pipeline Orchestration and Monitoring.doc`

When editing DAGs, read the scoped instructions file and an existing similar DAG before generating code.
