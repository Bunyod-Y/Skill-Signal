-- SkillSignal Phase 6: Silver test mirrors (ISOLATED skillsignal.test schema).
-- Same contracts as sql/04_silver_tables.sql, flat names in the test schema.
-- Synthetic fixture data only; production Silver tables are never touched by tests.

CREATE TABLE IF NOT EXISTS skillsignal.test.job_postings (
  posting_key            STRING NOT NULL,
  source                 STRING NOT NULL,
  source_job_id           STRING NOT NULL,
  country                STRING,
  posting_url            STRING,
  title_raw              STRING NOT NULL,
  title_norm             STRING NOT NULL,
  company_raw            STRING,
  company_norm           STRING,
  canonical_role         STRING,
  role_match_method      STRING,
  role_confidence        DOUBLE,
  seniority              STRING,
  seniority_confidence   DOUBLE,
  work_mode             STRING,
  work_mode_confidence   DOUBLE,
  employment_type        STRING,
  contract_nature        STRING,
  country_code           STRING,
  city                   STRING,
  location_area          ARRAY<STRING>,
  location_raw           STRING,
  latitude               DOUBLE,
  longitude              DOUBLE,
  source_category        STRING,
  posted_at             TIMESTAMP NOT NULL,
  salary_min_raw         DOUBLE,
  salary_max_raw         DOUBLE,
  salary_currency        STRING,
  salary_currency_assumed BOOLEAN NOT NULL,
  salary_period          STRING,
  salary_period_assumed BOOLEAN NOT NULL,
  salary_type            STRING NOT NULL,
  skills                 ARRAY<STRING>,
  dq_flags               ARRAY<STRING>,
  dedup_candidate_key    STRING,
  first_seen_at          TIMESTAMP NOT NULL,
  last_seen_at           TIMESTAMP NOT NULL,
  last_observed_run_id   STRING,
  observation_count      INT NOT NULL,
  source_status          STRING NOT NULL,
  payload_hash           STRING NOT NULL,
  bronze_run_id          STRING NOT NULL,
  valid_from             TIMESTAMP NOT NULL,
  updated_at             TIMESTAMP NOT NULL
)
COMMENT 'TEST mirror of skillsignal.silver.job_postings (fixture data only).'
CLUSTER BY (posting_key);

CREATE TABLE IF NOT EXISTS skillsignal.test.job_postings_history (
  posting_key            STRING NOT NULL,
  source                 STRING NOT NULL,
  source_job_id           STRING NOT NULL,
  country                STRING,
  posting_url            STRING,
  title_raw              STRING NOT NULL,
  title_norm             STRING NOT NULL,
  company_raw            STRING,
  company_norm           STRING,
  canonical_role         STRING,
  role_match_method      STRING,
  role_confidence        DOUBLE,
  seniority              STRING,
  seniority_confidence   DOUBLE,
  work_mode             STRING,
  work_mode_confidence   DOUBLE,
  employment_type        STRING,
  contract_nature        STRING,
  country_code           STRING,
  city                   STRING,
  location_area          ARRAY<STRING>,
  location_raw           STRING,
  latitude               DOUBLE,
  longitude              DOUBLE,
  source_category        STRING,
  posted_at             TIMESTAMP NOT NULL,
  salary_min_raw         DOUBLE,
  salary_max_raw         DOUBLE,
  salary_currency        STRING,
  salary_currency_assumed BOOLEAN NOT NULL,
  salary_period          STRING,
  salary_period_assumed BOOLEAN NOT NULL,
  salary_type            STRING NOT NULL,
  skills                 ARRAY<STRING>,
  dq_flags               ARRAY<STRING>,
  dedup_candidate_key    STRING,
  first_seen_at          TIMESTAMP NOT NULL,
  last_seen_at           TIMESTAMP NOT NULL,
  last_observed_run_id   STRING,
  observation_count      INT NOT NULL,
  source_status          STRING NOT NULL,
  payload_hash           STRING NOT NULL,
  bronze_run_id          STRING NOT NULL,
  valid_from             TIMESTAMP NOT NULL,
  updated_at             TIMESTAMP NOT NULL,
  valid_to               TIMESTAMP NOT NULL,
  closed_reason          STRING NOT NULL,
  closed_at              TIMESTAMP NOT NULL
)
COMMENT 'TEST mirror of skillsignal.silver.job_postings_history (fixture data only).'
CLUSTER BY (posting_key);

CREATE TABLE IF NOT EXISTS skillsignal.test.job_skills (
  posting_key            STRING NOT NULL,
  skill_key              STRING NOT NULL,
  display_name           STRING,
  category               STRING,
  matched_in             STRING NOT NULL,
  payload_hash           STRING NOT NULL,
  extracted_at           TIMESTAMP NOT NULL
)
COMMENT 'TEST mirror of skillsignal.silver.job_skills (fixture data only).'
CLUSTER BY (skill_key);

CREATE TABLE IF NOT EXISTS skillsignal.test.quarantine_job_postings (
  posting_key            STRING,
  source                 STRING,
  reason_code            STRING NOT NULL,
  details                STRING,
  payload                VARIANT,
  payload_hash           STRING,
  bronze_run_id          STRING,
  quarantined_at         TIMESTAMP NOT NULL,
  review_status          STRING NOT NULL
)
COMMENT 'TEST mirror of skillsignal.quarantine.job_postings (fixture data only).'
CLUSTER BY (reason_code);