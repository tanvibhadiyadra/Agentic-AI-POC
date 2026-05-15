---
name: airflow-dag-review
description: >
  Reviews Airflow DAG pull requests in datalake-airflow-jobs against the team PR checklist,
  orchestration standards, CI rules, and modularity conventions. Use when reviewing DAG changes,
  pre-merge validation, PR feedback, or auditing an existing DAG file for compliance.
  Do not use for scaffolding new DAGs — use airflow-dag-scaffold instead.
---

# Airflow DAG Review

## When this skill applies

- User asks to review a DAG file or DAG PR
- Pre-merge compliance check
- Auditing `DAG/*.py` against team standards

## Workflow

```
Review Progress:
- [ ] Step 1: Load standards
- [ ] Step 2: Read changed files
- [ ] Step 3: Run automated checks
- [ ] Step 4: Manual checklist review
- [ ] Step 5: Write structured feedback
```

### Step 1: Load standards

- [../airflow-dag-scaffold/references/pr-checklist.md](../airflow-dag-scaffold/references/pr-checklist.md)
- [../airflow-dag-scaffold/references/orchestration-standards.md](../airflow-dag-scaffold/references/orchestration-standards.md)
- `.github/instructions/airflow-dags.instructions.md`
- `.github/pull_request_template.md`

### Step 2: Read the DAG

Identify:

- DAG id, schedule, `max_active_runs`, callbacks
- Whether logic lives in functions vs top level
- Imports from `custom.common` vs duplicated code
- Owner row in `dag-owner-mappings.csv` for the dag id

Compare against a similar production DAG if the pattern is unclear.

### Step 3: Run automated checks

```bash
python .github/skills/airflow-dag-scaffold/scripts/validate_dag_structure.py DAG/<file>.py
python .github/workflows/workflow_scripts/analyze_top_level_code.py DAG/<file>.py
```

Report all FAIL/WARN output in the review.

### Step 4: Manual checklist

Score each PR template item (1–16) as Pass / Fail / N/A with a one-line rationale.

Pay extra attention to:

| Area | What to look for |
|------|------------------|
| Top-level code | S3/Glue/Snowflake calls outside operators |
| Retries | Present in `default_args` or per-task |
| Concurrency | `max_active_runs=1` unless justified |
| Secrets | No hardcoded passwords/keys |
| Ingestion | COPY not INSERT |
| Modularity | Shared logic in `custom/common` |
| Comments | Functions documented |
| Owner mapping | CSV row exists for new dag ids |

### Step 5: Feedback format

```markdown
## DAG Review: <filename>

### Summary
<1–2 sentences>

### Automated checks
- validate_dag_structure: PASS/FAIL
- top_level_code: PASS/FAIL

### Checklist (16 items)
| # | Item | Status | Notes |
|---|------|--------|-------|
| 1 | Top-level code | ... | ... |

### Findings
- 🔴 Critical: <must fix before merge>
- 🟡 Suggestion: <should improve>
- 🟢 Nice to have: <optional>

### Similar reference
<file path used as comparison>
```

## Severity guide

- **Critical:** CI will fail, security issue, data corruption risk, missing alerts on new DAG
- **Suggestion:** Standards deviation that may pass CI but hurts maintainability
- **Nice to have:** Style, comments, minor refactors
