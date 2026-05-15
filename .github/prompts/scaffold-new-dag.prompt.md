---
mode: agent
description: Scaffold a new Airflow DAG following datalake-airflow-jobs standards
---

Use the **airflow-dag-scaffold** skill.

## Initiative details

- **Purpose:** {{purpose}}
- **Owner team:** {{owner}}
- **Schedule:** {{schedule}}
- **Pattern:** {{pattern}} (glue-snowflake | dbt-batch | create_dag | trigger-only)
- **Source / target:** {{source_target}}

## Instructions

1. Follow the skill workflow end to end.
2. Mirror the closest existing DAG in `DAG/`.
3. Register owner in `dag-owner-mappings.csv`.
4. Run `validate_dag_structure.py` on the new file.
5. Output a PR description ready to paste.

If any required detail above is empty, ask before writing code.
