-- SkillSignal Gold serving layer (Phase 7, 2026-12-22)
-- Contract: docs/data-contracts.md section 10 (documented BEFORE creation).
-- All snap tables keyed by snapshot_id (BIGINT, unix epoch seconds of build time),
-- CLUSTER BY (snapshot_id), written with INSERT ... REPLACE WHERE snapshot_id = ... .
-- current_snapshot is a one-row atomic pointer; views filter to it.
-- Idempotent: CREATE ... IF NOT EXISTS; views CREATE OR REPLACE.

-- ============ Serving tables ============

CREATE TABLE IF NOT EXISTS skillsignal.gold.job_explorer_snap (
  snapshot_id BIGINT NOT NULL,
  posting_key STRING NOT NULL,
  source STRING NOT NULL,
  title_raw STRING,
  country STRING,
  country_code STRING,
  city STRING,
  location_area ARRAY<STRING>,
  canonical_role STRING,
  company_norm STRING,
  company_raw STRING,
  seniority STRING NOT NULL,
  work_mode STRING NOT NULL,
  employment_type STRING NOT NULL,
  contract_nature STRING NOT NULL,
  skills ARRAY<STRING> NOT NULL,
  salary_min_raw DOUBLE,
  salary_max_raw DOUBLE,
  salary_type STRING NOT NULL,
  salary_currency STRING,
  salary_currency_assumed BOOLEAN NOT NULL,
  salary_period STRING,
  salary_period_assumed BOOLEAN NOT NULL,
  posted_at TIMESTAMP,
  first_seen_at TIMESTAMP,
  last_seen_at TIMESTAMP,
  observation_count INT NOT NULL,
  dq_flags ARRAY<STRING> NOT NULL,
  posting_url STRING COMMENT 'original source URL - attribution duty'
) CLUSTER BY (snapshot_id);

CREATE TABLE IF NOT EXISTS skillsignal.gold.role_daily_metrics_snap (
  snapshot_id BIGINT NOT NULL,
  metric_date DATE NOT NULL COMMENT 'publication date (posted_at)',
  country_code STRING,
  canonical_role STRING NOT NULL COMMENT 'unmatched roles labeled unmatched',
  seniority STRING NOT NULL,
  work_mode STRING NOT NULL,
  postings_observed INT NOT NULL,
  postings_new INT NOT NULL COMMENT 'published AND first seen by SkillSignal the same day',
  distinct_companies INT NOT NULL
) CLUSTER BY (snapshot_id);

CREATE TABLE IF NOT EXISTS skillsignal.gold.skill_daily_metrics_snap (
  snapshot_id BIGINT NOT NULL,
  metric_date DATE NOT NULL COMMENT 'publication date (posted_at)',
  country_code STRING,
  canonical_role STRING NOT NULL COMMENT 'unmatched roles labeled unmatched',
  skill_key STRING NOT NULL,
  postings_with_skill INT NOT NULL,
  postings_in_group INT NOT NULL COMMENT 'distinct postings published that day in country+role (denominator)',
  demand_pct DOUBLE NOT NULL COMMENT 'postings_with_skill / postings_in_group'
) CLUSTER BY (snapshot_id);

CREATE TABLE IF NOT EXISTS skillsignal.gold.source_coverage_snap (
  snapshot_id BIGINT NOT NULL,
  source STRING NOT NULL,
  country_code STRING,
  postings_observed INT NOT NULL,
  postings_new_in_snapshot INT NOT NULL COMMENT 'first seen on the snapshot build date',
  distinct_companies INT NOT NULL,
  postings_with_skills INT NOT NULL,
  postings_without_skills INT NOT NULL COMMENT 'extraction coverage numerator/denominator parts',
  postings_salary_disclosed INT NOT NULL,
  postings_salary_predicted INT NOT NULL,
  postings_salary_unknown INT NOT NULL,
  postings_salary_excluded_from_stats INT NOT NULL COMMENT 'SALARY_OUTLIER flagged - never aggregated',
  first_posted_at TIMESTAMP,
  last_posted_at TIMESTAMP,
  last_ingested_at TIMESTAMP COMMENT 'max first_seen_at - newest payload ingested',
  last_observed_at TIMESTAMP COMMENT 'max last_seen_at - newest observation'
) CLUSTER BY (snapshot_id);

-- One-row atomic pointer; updated ONLY after all validation checks pass.
CREATE TABLE IF NOT EXISTS skillsignal.gold.current_snapshot (
  snapshot_id BIGINT NOT NULL,
  published_at TIMESTAMP NOT NULL,
  built_at TIMESTAMP NOT NULL,
  silver_rows INT NOT NULL
);

-- ============ Consumption views (always pinned to the published snapshot) ============

CREATE OR REPLACE VIEW skillsignal.gold.v_job_explorer AS
SELECT s.*, c.published_at
FROM skillsignal.gold.job_explorer_snap s
JOIN skillsignal.gold.current_snapshot c USING (snapshot_id);

CREATE OR REPLACE VIEW skillsignal.gold.v_role_daily_metrics AS
SELECT s.*, c.published_at
FROM skillsignal.gold.role_daily_metrics_snap s
JOIN skillsignal.gold.current_snapshot c USING (snapshot_id);

CREATE OR REPLACE VIEW skillsignal.gold.v_skill_daily_metrics AS
SELECT s.metric_date, s.country_code, s.canonical_role, s.skill_key,
       d.display_name, d.category,
       s.postings_with_skill, s.postings_in_group, s.demand_pct,
       RANK() OVER (PARTITION BY s.country_code, s.metric_date ORDER BY s.postings_with_skill DESC) AS rank_in_country,
       RANK() OVER (PARTITION BY s.canonical_role, s.metric_date ORDER BY s.postings_with_skill DESC) AS rank_in_role,
       c.published_at
FROM skillsignal.gold.skill_daily_metrics_snap s
JOIN skillsignal.metadata.skill_dictionary d ON s.skill_key = d.skill_key
JOIN skillsignal.gold.current_snapshot c USING (snapshot_id);

CREATE OR REPLACE VIEW skillsignal.gold.v_source_coverage AS
SELECT s.*, c.published_at
FROM skillsignal.gold.source_coverage_snap s
JOIN skillsignal.gold.current_snapshot c USING (snapshot_id);

-- One-row market KPIs. Counts only - salary statistics are NOT published here.
-- salary_benchmarks_available is computed, never asserted.
CREATE OR REPLACE VIEW skillsignal.gold.v_market_overview AS
WITH agg AS (
  SELECT
    count(DISTINCT je.posting_key) AS postings_total,
    count(DISTINCT je.company_norm) AS distinct_companies,
    count(DISTINCT je.country_code) AS countries,
    count(DISTINCT je.canonical_role) AS roles,
    count(DISTINCT CASE WHEN date(je.first_seen_at) = date(c.built_at) THEN je.posting_key END) AS postings_new,
    count(DISTINCT CASE WHEN je.work_mode = 'remote' THEN je.posting_key END) AS remote_postings,
    count(DISTINCT CASE WHEN je.work_mode = 'hybrid' THEN je.posting_key END) AS hybrid_postings,
    count(DISTINCT CASE WHEN je.work_mode = 'onsite' THEN je.posting_key END) AS onsite_postings,
    count(DISTINCT CASE WHEN je.work_mode = 'unknown' THEN je.posting_key END) AS unknown_work_mode_postings,
    count(DISTINCT CASE WHEN je.seniority = 'senior' THEN je.posting_key END) AS senior_postings,
    count(DISTINCT CASE WHEN je.seniority = 'lead' THEN je.posting_key END) AS lead_postings,
    count(DISTINCT CASE WHEN je.seniority = 'junior' THEN je.posting_key END) AS junior_postings,
    count(DISTINCT CASE WHEN je.seniority = 'unknown' THEN je.posting_key END) AS unknown_seniority_postings,
    count(DISTINCT CASE WHEN size(je.skills) > 0 THEN je.posting_key END) AS postings_with_skills,
    count(DISTINCT CASE WHEN je.salary_type = 'disclosed' THEN je.posting_key END) AS postings_salary_disclosed,
    count(DISTINCT CASE WHEN je.salary_type = 'predicted' THEN je.posting_key END) AS postings_salary_predicted,
    count(DISTINCT CASE WHEN je.salary_type = 'unknown' THEN je.posting_key END) AS postings_salary_unknown,
    count(DISTINCT CASE WHEN array_contains(je.dq_flags, 'SALARY_OUTLIER') THEN je.posting_key END) AS postings_salary_excluded_from_stats,
    count(DISTINCT CASE WHEN je.salary_currency_assumed = false AND je.salary_period_assumed = false
                          AND je.salary_type = 'disclosed'
                          AND NOT array_contains(je.dq_flags, 'SALARY_OUTLIER') THEN je.posting_key END) AS verified_disclosed_salary_postings,
    min(je.posted_at) AS first_posted_at,
    max(je.posted_at) AS last_posted_at
  FROM skillsignal.gold.job_explorer_snap je
  CROSS JOIN skillsignal.gold.current_snapshot c
  WHERE je.snapshot_id = c.snapshot_id
)
SELECT
  c.snapshot_id, c.published_at,
  a.*,
  CASE WHEN a.postings_total > 0
       THEN round(a.postings_with_skills / a.postings_total * 100, 2) END AS skill_extraction_coverage_pct,
  a.verified_disclosed_salary_postings > 0 AS salary_benchmarks_available,
  CASE WHEN a.verified_disclosed_salary_postings = 0
       THEN 'unavailable: no verified currency and salary-period groups (all current groups carry unverified assumptions); counts only'
       ELSE 'available' END AS salary_benchmark_note
FROM skillsignal.gold.current_snapshot c CROSS JOIN agg a;

-- Salary benchmarks ONLY for verified currency/period groups (assumed = false),
-- disclosed only, SALARY_OUTLIER excluded. Zero rows today = explicit unavailability.
CREATE OR REPLACE VIEW skillsignal.gold.v_salary_benchmarks AS
SELECT
  je.country_code,
  coalesce(je.canonical_role, 'unmatched') AS canonical_role,
  je.salary_currency, je.salary_period,
  count(DISTINCT je.posting_key) AS sample_size,
  percentile_cont(0.25) WITHIN GROUP (ORDER BY je.salary_min_raw) AS p25_salary_min,
  percentile_cont(0.50) WITHIN GROUP (ORDER BY je.salary_min_raw) AS median_salary_min,
  percentile_cont(0.75) WITHIN GROUP (ORDER BY je.salary_min_raw) AS p75_salary_min,
  percentile_cont(0.25) WITHIN GROUP (ORDER BY je.salary_max_raw) AS p25_salary_max,
  percentile_cont(0.50) WITHIN GROUP (ORDER BY je.salary_max_raw) AS median_salary_max,
  percentile_cont(0.75) WITHIN GROUP (ORDER BY je.salary_max_raw) AS p75_salary_max,
  min(je.salary_min_raw) AS min_salary_min,
  max(je.salary_max_raw) AS max_salary_max
FROM skillsignal.gold.v_job_explorer je
WHERE je.salary_currency_assumed = false
  AND je.salary_period_assumed = false
  AND je.salary_type = 'disclosed'
  AND NOT array_contains(je.dq_flags, 'SALARY_OUTLIER')
  AND je.salary_min_raw IS NOT NULL AND je.salary_max_raw IS NOT NULL
GROUP BY je.country_code, coalesce(je.canonical_role, 'unmatched'), je.salary_currency, je.salary_period;

-- Skill co-occurrence from the published snapshot (weak evidence: truncated
-- Adzuna descriptions bound extraction coverage; a missing skill is not proof
-- it is not required).
CREATE OR REPLACE VIEW skillsignal.gold.v_skill_cooccurrence AS
WITH exploded AS (
  SELECT posting_key, posexplode(skills) AS (pos, sk)
  FROM skillsignal.gold.v_job_explorer
  WHERE size(skills) >= 2
)
SELECT e1.sk AS skill_a, e2.sk AS skill_b, count(DISTINCT e1.posting_key) AS postings_with_pair
FROM exploded e1
JOIN exploded e2 ON e1.posting_key = e2.posting_key AND e1.pos < e2.pos
GROUP BY e1.sk, e2.sk;