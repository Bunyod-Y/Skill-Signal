-- SkillSignal infrastructure setup (idempotent)
-- Phase 4, 2026-12-22. Approved catalog/schema/metadata setup only.
-- Bronze business tables are intentionally NOT created here (ingestion phase).
-- Re-running is safe: CREATE ... IF NOT EXISTS; seeds insert only into empty tables.

CREATE CATALOG IF NOT EXISTS skillsignal;

CREATE SCHEMA IF NOT EXISTS skillsignal.bronze;
CREATE SCHEMA IF NOT EXISTS skillsignal.silver;
CREATE SCHEMA IF NOT EXISTS skillsignal.gold;
CREATE SCHEMA IF NOT EXISTS skillsignal.metadata;
CREATE SCHEMA IF NOT EXISTS skillsignal.quarantine;

-- ============ Configuration tables ============

CREATE TABLE IF NOT EXISTS skillsignal.metadata.role_aliases (
  canonical_role STRING NOT NULL,
  alias STRING NOT NULL,
  active BOOLEAN NOT NULL
) CLUSTER BY (canonical_role);

CREATE TABLE IF NOT EXISTS skillsignal.metadata.skill_dictionary (
  skill_key STRING NOT NULL,
  display_name STRING NOT NULL,
  regex_pattern STRING NOT NULL,
  category STRING,
  active BOOLEAN NOT NULL,
  updated_at TIMESTAMP NOT NULL
) CLUSTER BY (skill_key);

CREATE TABLE IF NOT EXISTS skillsignal.metadata.api_request_budget (
  source STRING NOT NULL,
  daily_request_limit INT NOT NULL,
  active BOOLEAN NOT NULL,
  notes STRING
);

CREATE TABLE IF NOT EXISTS skillsignal.metadata.source_policies (
  source STRING NOT NULL,
  payload_storage_allowed BOOLEAN NOT NULL,
  attribution_required BOOLEAN NOT NULL,
  attribution_text STRING,
  retention_days INT COMMENT 'NULL = keep while research use continues',
  purge_on_request BOOLEAN NOT NULL,
  status STRING NOT NULL,
  notes STRING
);

-- ============ Run bookkeeping tables ============

CREATE TABLE IF NOT EXISTS skillsignal.metadata.ingestion_runs (
  run_id STRING NOT NULL,
  scheduled_at TIMESTAMP NOT NULL,
  started_at TIMESTAMP NOT NULL,
  finished_at TIMESTAMP,
  status STRING NOT NULL COMMENT 'running|succeeded|failed',
  records_fetched INT,
  records_new INT,
  records_changed INT,
  api_calls_used INT,
  error_summary STRING
) CLUSTER BY (scheduled_at);

CREATE TABLE IF NOT EXISTS skillsignal.metadata.query_manifests (
  run_id STRING NOT NULL,
  source STRING NOT NULL,
  endpoint STRING NOT NULL,
  request_params VARIANT NOT NULL COMMENT 'credentials NEVER included',
  http_status INT,
  records_returned INT,
  attempt INT,
  duration_ms INT,
  called_at TIMESTAMP NOT NULL
) CLUSTER BY (run_id);

CREATE TABLE IF NOT EXISTS skillsignal.metadata.checkpoints (
  source STRING NOT NULL,
  scope STRING NOT NULL,
  last_success_at TIMESTAMP NOT NULL,
  window_params VARIANT
) CLUSTER BY (source);

CREATE TABLE IF NOT EXISTS skillsignal.metadata.snapshot_registry (
  snapshot_id BIGINT NOT NULL,
  run_id STRING NOT NULL,
  status STRING NOT NULL COMMENT 'building|validated|published|failed',
  built_at TIMESTAMP NOT NULL,
  published_at TIMESTAMP,
  checks VARIANT,
  row_counts VARIANT
) CLUSTER BY (snapshot_id);

-- ============ Seeds (insert only when the table is empty) ============
-- NOTE: regex strings use doubled backslashes (Spark SQL string escaping),
-- e.g. '\\bpython\\b' stores the pattern \bpython\b.

INSERT INTO skillsignal.metadata.role_aliases
SELECT * FROM VALUES
  ('data_engineer','data engineer',true),
  ('big_data_engineer','big data engineer',true),
  ('analytics_engineer','analytics engineer',true),
  ('data_analyst','data analyst',true),
  ('data_scientist','data scientist',true),
  ('bi_developer','bi developer',true),
  ('bi_developer','business intelligence developer',true),
  ('data_architect','data architect',true),
  ('ml_engineer','machine learning engineer',true),
  ('ml_engineer','ml engineer',true),
  ('ai_engineer','ai engineer',true),
  ('ai_engineer','artificial intelligence engineer',true),
  ('databricks_engineer','databricks engineer',true)
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.metadata.role_aliases);

INSERT INTO skillsignal.metadata.skill_dictionary
SELECT * FROM VALUES
  ('python','Python','\\bpython\\b','language',true,current_timestamp()),
  ('sql','SQL','\\bsql\\b','language',true,current_timestamp()),
  ('spark','Apache Spark','\\bspark\\b','data_platform',true,current_timestamp()),
  ('databricks','Databricks','\\bdatabricks\\b','data_platform',true,current_timestamp()),
  ('kafka','Apache Kafka','\\bkafka\\b','data_platform',true,current_timestamp()),
  ('airflow','Apache Airflow','\\bairflow\\b','orchestration',true,current_timestamp()),
  ('aws','AWS','\\b(aws|amazon web services)\\b','cloud',true,current_timestamp()),
  ('azure','Azure','\\bazure\\b','cloud',true,current_timestamp()),
  ('gcp','GCP','\\b(gcp|google cloud platform|google cloud)\\b','cloud',true,current_timestamp()),
  ('snowflake','Snowflake','\\bsnowflake\\b','data_platform',true,current_timestamp()),
  ('dbt','dbt','\\bdbt\\b','data_platform',true,current_timestamp()),
  ('docker','Docker','\\bdocker\\b','devops',true,current_timestamp()),
  ('kubernetes','Kubernetes','\\b(kubernetes|k8s)\\b','devops',true,current_timestamp()),
  ('terraform','Terraform','\\bterraform\\b','devops',true,current_timestamp()),
  ('git','Git','\\bgit\\b','devops',true,current_timestamp())
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.metadata.skill_dictionary);

INSERT INTO skillsignal.metadata.api_request_budget
SELECT * FROM VALUES
  ('adzuna', 0, false,
   '25 test calls pending activation - every call requires explicit user approval'),
  ('remotive', 4, false,
   'disabled pending ToS review; embedded legal notice advises max 4 GETs/day')
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.metadata.api_request_budget);

INSERT INTO skillsignal.metadata.source_policies
SELECT * FROM VALUES
  ('adzuna', true, true, 'The Adzuna API - https://www.adzuna.com', CAST(NULL AS INT), true,
   'active_research',
   'Personal/academic research use per Adzuna API ToS (fetched 2026-12-22); purge procedure documented; termination clause honored'),
  ('remotive', false, true, 'Remotive - https://remotive.com', 90, true,
   'pending_tos_review',
   'Legal notice permits display with attribution + links; persistent storage and historical analytics NOT verified; full ToS page unread (blocked by user gate 2026-12-22)')
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.metadata.source_policies);
