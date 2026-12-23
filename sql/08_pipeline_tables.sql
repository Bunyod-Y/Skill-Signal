-- Phase 8: pipeline orchestration observability tables.
-- Schemas documented in docs/data-contracts.md section 11 BEFORE creation.
-- Idempotent (CREATE IF NOT EXISTS); MERGE-idempotent writes are performed by
-- src/orchestration. Credentials never appear in any column.

CREATE TABLE IF NOT EXISTS skillsignal.metadata.pipeline_runs (
  pipeline_run_id STRING NOT NULL COMMENT 'pipeline-<job_run_id> or explicit test id; identical across all tasks of a run',
  job_run_id BIGINT COMMENT 'Databricks job run id; NULL when run outside a job',
  environment STRING NOT NULL COMMENT 'prod | test',
  execution_mode STRING NOT NULL COMMENT 'dry_run | reprocess_existing | daily_ingestion',
  sources STRING COMMENT 'requested source selection (comma-separated)',
  processing_date DATE COMMENT 'reference date; informational (adapters use source-relative windows)',
  allow_external_calls BOOLEAN NOT NULL COMMENT 'master gate for all external requests',
  status STRING NOT NULL COMMENT 'running | succeeded | partial | failed | interrupted',
  started_at TIMESTAMP NOT NULL COMMENT 'pipeline start (preflight)',
  ended_at TIMESTAMP COMMENT 'set by run_finalization, always written after completion',
  task_summary VARIANT COMMENT 'task_key -> status map, written by finalization',
  metrics VARIANT COMMENT 'rolled-up metrics: bronze counters, silver write counts, gold publication outcome, api_calls_used',
  error STRING COMMENT 'primary failure reason, if any'
)
CLUSTER BY (pipeline_run_id);

CREATE TABLE IF NOT EXISTS skillsignal.metadata.pipeline_task_runs (
  pipeline_run_id STRING NOT NULL COMMENT 'joins pipeline_runs',
  task_key STRING NOT NULL COMMENT 'preflight_validation | bronze_ingestion | silver_processing | gold_publication | run_finalization',
  environment STRING NOT NULL COMMENT 'prod | test',
  status STRING NOT NULL COMMENT 'running | succeeded | failed | skipped',
  started_at TIMESTAMP NOT NULL,
  ended_at TIMESTAMP,
  metrics VARIANT COMMENT 'task-specific counters and outcomes',
  error STRING COMMENT 'failure reason, if any'
)
CLUSTER BY (pipeline_run_id);