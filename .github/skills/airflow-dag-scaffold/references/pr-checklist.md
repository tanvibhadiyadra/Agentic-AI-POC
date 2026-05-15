# PR checklist for DAG changes

Source: `.github/pull_request_template.md`. Verify each item before opening a PR.

| # | Check | Requirement |
|---|-------|-------------|
| 1 | Top-level code | No API calls or heavy logic at module level — only in task callables |
| 2 | Env / variables | Static non-sensitive values in Airflow Variables; restricted values in SSM |
| 3 | Data ingestion | Snowflake loads use COPY, not INSERT |
| 4 | Data copy | Storage integration for S3 ↔ Snowflake sync |
| 5 | DAG retry | Retries enabled in `default_args` or per-task where appropriate |
| 6 | Warehouse & roles | Appropriate warehouse size; service roles for Snowflake |
| 7 | Concurrency | `max_active_runs=1` unless parallel runs are justified |
| 8 | Code quality | Nesting ≤3 levels; functions ≤20 lines where practical |
| 9 | Modularity | No boilerplate duplicated across DAGs — use `custom/common` |
| 10 | No repeated code | Parameterized shared functions |
| 11 | Hardcode checks | No secrets; no hardcoded env in DDL/DML/Python; parameterize changing paths/URLs |
| 12 | Exception handling | Specific handlers (e.g. 4xx/5xx), not generic catch-all |
| 13 | Unused imports | Remove all unused imports |
| 14 | Code comments | Document each function and critical logic |
| 15 | GIT linter | All CI checks pass or failures justified in PR |
| 16 | PR description | What changed, why, and pipeline/data impact |

## CI workflows to expect

- `top_level_code_validation.yml` — AST scan for forbidden top-level code
- `pylint_validation.yml` — flake8 on changed Python files
- `file_name_lint_validation.yml` — `[a-z0-9_]*.py` naming
- `jira_validations.yml` — branch, commit, PR title format
- `audit_and_email_lint_validation.yml` — audit/email module imports where required
- `mwaa-dag-sync-*.yml` — deploy to MWAA per environment

## PR description template

```markdown
## Summary
[What this DAG does]

## Why
[Business/driver for the change]

## Pipeline behavior
[Schedule, triggers, upstream/downstream impact]

## Data outcome
[Tables/schemas affected, backfill needs]

## Checklist
[Reference completed items from PR template]
```
