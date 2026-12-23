-- SkillSignal Phase 5: Bronze envelope tables + observation tracking + metadata extensions.
-- Idempotent; contract documented in docs/data-contracts.md section 7 BEFORE creation.
-- Executed on 2026-12-22 (via a column-guarded driver for the ALTERs).

CREATE TABLE IF NOT EXISTS skillsignal.bronze.adzuna_jobs (
  run_id STRING NOT NULL,
  source STRING NOT NULL,
  ingested_at TIMESTAMP NOT NULL,
  request_context VARIANT NOT NULL,
  payload VARIANT NOT NULL,
  payload_hash STRING NOT NULL
) CLUSTER BY (ingested_at);

CREATE TABLE IF NOT EXISTS skillsignal.bronze.remotive_jobs (
  run_id STRING NOT NULL,
  source STRING NOT NULL,
  ingested_at TIMESTAMP NOT NULL,
  request_context VARIANT NOT NULL,
  payload VARIANT NOT NULL,
  payload_hash STRING NOT NULL
) CLUSTER BY (ingested_at);

-- Lightweight observation tracking: one row per (run_id, posting_key) for
-- postings fetched with an unchanged payload hash. No payload duplication.
CREATE TABLE IF NOT EXISTS skillsignal.metadata.posting_observations (
  run_id STRING NOT NULL,
  source STRING NOT NULL,
  posting_key STRING NOT NULL,
  observed_at TIMESTAMP NOT NULL
) CLUSTER BY (posting_key);

-- Budget enforcement extensions: monthly budget + explicitly approved test calls.
ALTER TABLE skillsignal.metadata.api_request_budget
  ADD COLUMN IF NOT EXISTS monthly_request_limit INT;
ALTER TABLE skillsignal.metadata.api_request_budget
  ADD COLUMN IF NOT EXISTS approved_test_calls_remaining INT
  COMMENT 'user-approved real API test calls; NULL = none approved';

-- Run counter extensions (fetched/new/changed already existed from Phase 4).
ALTER TABLE skillsignal.metadata.ingestion_runs
  ADD COLUMN IF NOT EXISTS records_filtered INT;
ALTER TABLE skillsignal.metadata.ingestion_runs
  ADD COLUMN IF NOT EXISTS records_unchanged INT;
ALTER TABLE skillsignal.metadata.ingestion_runs
  ADD COLUMN IF NOT EXISTS records_failed INT;
ALTER TABLE skillsignal.metadata.ingestion_runs
  ADD COLUMN IF NOT EXISTS records_retry_skipped INT;
