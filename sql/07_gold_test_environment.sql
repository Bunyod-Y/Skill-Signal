-- SkillSignal Gold test environment (Phase 7, 2026-12-22)
-- Mirrors of the gold serving tables + registry in skillsignal.test,
-- plus test-pinned consumption views. Idempotent. Run AFTER 06_gold_tables.sql.
-- NEVER touched by production publication code paths (tests only, synthetic fixtures).

CREATE TABLE IF NOT EXISTS skillsignal.test.job_explorer_snap LIKE skillsignal.gold.job_explorer_snap;
CREATE TABLE IF NOT EXISTS skillsignal.test.role_daily_metrics_snap LIKE skillsignal.gold.role_daily_metrics_snap;
CREATE TABLE IF NOT EXISTS skillsignal.test.skill_daily_metrics_snap LIKE skillsignal.gold.skill_daily_metrics_snap;
CREATE TABLE IF NOT EXISTS skillsignal.test.source_coverage_snap LIKE skillsignal.gold.source_coverage_snap;
CREATE TABLE IF NOT EXISTS skillsignal.test.current_snapshot LIKE skillsignal.gold.current_snapshot;
CREATE TABLE IF NOT EXISTS skillsignal.test.snapshot_registry LIKE skillsignal.metadata.snapshot_registry;

-- ============ Test-pinned consumption views (same semantics as prod views) ============

CREATE OR REPLACE VIEW skillsignal.test.v_job_explorer AS
SELECT s.*, c.published_at
FROM skillsignal.test.job_explorer_snap s
JOIN skillsignal.test.current_snapshot c USING (snapshot_id);

CREATE OR REPLACE VIEW skillsignal.test.v_role_daily_metrics AS
SELECT s.*, c.published_at
FROM skillsignal.test.role_daily_metrics_snap s
JOIN skillsignal.test.current_snapshot c USING (snapshot_id);

CREATE OR REPLACE VIEW skillsignal.test.v_skill_daily_metrics AS
SELECT s.metric_date, s.country_code, s.canonical_role, s.skill_key,
       d.display_name, d.category,
       s.postings_with_skill, s.postings_in_group, s.demand_pct,
       RANK() OVER (PARTITION BY s.country_code, s.metric_date ORDER BY s.postings_with_skill DESC) AS rank_in_country,
       RANK() OVER (PARTITION BY s.canonical_role, s.metric_date ORDER BY s.postings_with_skill DESC) AS rank_in_role,
       c.published_at
FROM skillsignal.test.skill_daily_metrics_snap s
JOIN skillsignal.test.skill_dictionary d ON s.skill_key = d.skill_key
JOIN skillsignal.test.current_snapshot c USING (snapshot_id);

CREATE OR REPLACE VIEW skillsignal.test.v_source_coverage AS
SELECT s.*, c.published_at
FROM skillsignal.test.source_coverage_snap s
JOIN skillsignal.test.current_snapshot c USING (snapshot_id);

CREATE OR REPLACE VIEW skillsignal.test.v_market_overview AS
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
  FROM skillsignal.test.job_explorer_snap je
  CROSS JOIN skillsignal.test.current_snapshot c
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
FROM skillsignal.test.current_snapshot c CROSS JOIN agg a;

CREATE OR REPLACE VIEW skillsignal.test.v_salary_benchmarks AS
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
FROM skillsignal.test.v_job_explorer je
WHERE je.salary_currency_assumed = false
  AND je.salary_period_assumed = false
  AND je.salary_type = 'disclosed'
  AND NOT array_contains(je.dq_flags, 'SALARY_OUTLIER')
  AND je.salary_min_raw IS NOT NULL AND je.salary_max_raw IS NOT NULL
GROUP BY je.country_code, coalesce(je.canonical_role, 'unmatched'), je.salary_currency, je.salary_period;

CREATE OR REPLACE VIEW skillsignal.test.v_skill_cooccurrence AS
WITH exploded AS (
  SELECT posting_key, posexplode(skills) AS (pos, sk)
  FROM skillsignal.test.v_job_explorer
  WHERE size(skills) >= 2
)
SELECT e1.sk AS skill_a, e2.sk AS skill_b, count(DISTINCT e1.posting_key) AS postings_with_pair
FROM exploded e1
JOIN exploded e2 ON e1.posting_key = e2.posting_key AND e1.pos < e2.pos
GROUP BY e1.sk, e2.sk;