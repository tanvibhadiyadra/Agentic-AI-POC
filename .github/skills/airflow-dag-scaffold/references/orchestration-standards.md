# Orchestration standards (MWAA / datalake-airflow-jobs)

Distilled from Enterprise Data orchestration guidelines. Full source: `Documents/Data Pipeline Orchestration and Monitoring.doc`.

## 1. Designing robust pipelines

- **Modular design:** Break pipelines into smaller, reusable, independent tasks. Use `TaskGroup` for logical sections.
- **Clear dependencies:** Define upstream/downstream explicitly with `>>` / `<<`. Avoid implicit ordering.
- **Idempotence:** Tasks must be safe to retry without duplicating or corrupting data.
- **Fail-safe:** Configure retries, timeouts, and branch/fallback paths where appropriate.
- **Parameterization:** Use `params`, `dag_run.conf`, and Airflow Variables — not hardcoded paths or env values.

## 2. Scheduling and execution

- **Concurrency:** `max_active_runs=1` unless parallel ingestion is explicitly required and resource impact is understood.
- **No overlap:** The next execution of the same DAG must not start while the current run is still active.
- **Historical loads:** Prefer a separate historical DAG when one-time or backfill logic would complicate the regular DAG.
- **Version control:** All DAG code is managed and deployed via Git → GitHub Actions → MWAA S3 sync.

## 3. Monitoring and observability

- **Logging:** CloudWatch via MWAA; Datadog for aggregated monitoring.
- **Alerts:** Use `custom.common.email_alert.email_alert` (failure) and `email_on_success` (success) at DAG level.
- **Owners:** Register every new `dag_id` in `DAG/custom/common/dag-owner-mappings.csv`.
- **Metrics:** Monitor task duration, success rates, and SLA breaches in Airflow UI and Datadog.

## 4. Failure recovery

- **Retries:** Enable with sensible `retry_delay`; handle transient AWS/Snowflake failures.
- **Checkpointing:** Use batch/watermark tables to track progress and avoid reprocessing completed work.
- **Error isolation:** Design tasks to fail independently; avoid one failure cascading across unrelated stages.
- **Alert context:** Ensure failure callbacks include enough context for on-call troubleshooting.

## 5. Security and compliance

- No hardcoded credentials, tokens, or environment-specific URLs in DAG files.
- Secrets via SSM (`custom.common.ssm_client`); non-sensitive config via Airflow Variables.
- Snowflake: use service roles and appropriately sized warehouses.
- S3 ↔ Snowflake: storage integration — not embedded AWS access keys.

## 6. Airflow-specific

- No top-level executable code (validated in CI).
- Snowflake ingestion via COPY, not INSERT loops.
- Modularity: shared logic in `DAG/custom/common/`, not copy-pasted across DAGs.
