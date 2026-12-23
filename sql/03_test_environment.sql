-- SkillSignal Phase 5: isolated dry-run test environment (skillsignal.test).
-- Mock fixtures only: production tables and production checkpoints are NEVER
-- written or advanced by tests. Seeds are configuration, not data.

CREATE SCHEMA IF NOT EXISTS skillsignal.test;

CREATE TABLE IF NOT EXISTS skillsignal.test.bronze_adzuna_jobs (
  run_id STRING NOT NULL, source STRING NOT NULL, ingested_at TIMESTAMP NOT NULL,
  request_context VARIANT NOT NULL, payload VARIANT NOT NULL, payload_hash STRING NOT NULL
) CLUSTER BY (ingested_at);

CREATE TABLE IF NOT EXISTS skillsignal.test.bronze_remotive_jobs (
  run_id STRING NOT NULL, source STRING NOT NULL, ingested_at TIMESTAMP NOT NULL,
  request_context VARIANT NOT NULL, payload VARIANT NOT NULL, payload_hash STRING NOT NULL
) CLUSTER BY (ingested_at);

CREATE TABLE IF NOT EXISTS skillsignal.test.ingestion_runs (
  run_id STRING NOT NULL, scheduled_at TIMESTAMP NOT NULL, started_at TIMESTAMP NOT NULL,
  finished_at TIMESTAMP, status STRING NOT NULL,
  records_fetched INT, records_new INT, records_changed INT, api_calls_used INT,
  error_summary STRING, records_filtered INT, records_unchanged INT,
  records_failed INT, records_retry_skipped INT
) CLUSTER BY (scheduled_at);

CREATE TABLE IF NOT EXISTS skillsignal.test.query_manifests (
  run_id STRING NOT NULL, source STRING NOT NULL, endpoint STRING NOT NULL,
  request_params VARIANT NOT NULL, http_status INT NOT NULL,
  records_returned INT NOT NULL, attempt INT NOT NULL, duration_ms INT NOT NULL,
  called_at TIMESTAMP NOT NULL
) CLUSTER BY (run_id);

CREATE TABLE IF NOT EXISTS skillsignal.test.checkpoints (
  source STRING NOT NULL, scope STRING NOT NULL,
  last_success_at TIMESTAMP NOT NULL, window_params VARIANT NOT NULL
) CLUSTER BY (source);

CREATE TABLE IF NOT EXISTS skillsignal.test.posting_observations (
  run_id STRING NOT NULL, source STRING NOT NULL, posting_key STRING NOT NULL,
  observed_at TIMESTAMP NOT NULL
) CLUSTER BY (posting_key);

CREATE TABLE IF NOT EXISTS skillsignal.test.api_request_budget (
  source STRING NOT NULL, daily_request_limit INT NOT NULL, active BOOLEAN NOT NULL,
  notes STRING, monthly_request_limit INT, approved_test_calls_remaining INT
) CLUSTER BY (source);

CREATE TABLE IF NOT EXISTS skillsignal.test.source_policies (
  source STRING NOT NULL, payload_storage_allowed BOOLEAN NOT NULL,
  attribution_required BOOLEAN NOT NULL, retention_days INT,
  purge_on_removal BOOLEAN, status STRING NOT NULL, notes STRING
) CLUSTER BY (source);

CREATE TABLE IF NOT EXISTS skillsignal.test.role_aliases (
  canonical_role STRING NOT NULL, alias STRING NOT NULL, active BOOLEAN NOT NULL
) CLUSTER BY (canonical_role);

-- Test-only config seeds (offline MockAdapter; guarded to stay idempotent).
INSERT INTO skillsignal.test.api_request_budget
SELECT 'adzuna', 100, true, 'test env - offline MockAdapter only', NULL, NULL
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.test.api_request_budget);
INSERT INTO skillsignal.test.api_request_budget
SELECT 'remotive', 4, true, 'test env - offline MockAdapter only', NULL, NULL
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.test.api_request_budget
                  WHERE source = 'remotive');

INSERT INTO skillsignal.test.source_policies
SELECT 'adzuna', true, true, NULL, NULL, 'test_env', 'test env - storage allowed for mocks'
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.test.source_policies);
INSERT INTO skillsignal.test.source_policies
SELECT 'remotive', true, true, NULL, NULL, 'test_env', 'test env - storage allowed for mocks'
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.test.source_policies
                   WHERE source = 'remotive');

INSERT INTO skillsignal.test.role_aliases
SELECT canonical_role, alias, active FROM skillsignal.metadata.role_aliases
WHERE NOT EXISTS (SELECT 1 FROM skillsignal.test.role_aliases);
