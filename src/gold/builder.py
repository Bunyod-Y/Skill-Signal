"""Gold snapshot builder (Phase 7).

Builds the four Gold serving datasets for one snapshot_id from Silver
current tables, using INSERT ... REPLACE WHERE snapshot_id = <id> so a
retry with the same snapshot_id is an idempotent rebuild (atomic per
statement). Silver is strictly read-only here.

Metric definitions (docs/data-contracts.md section 10):
- job_explorer_snap: one row per currently-observed posting per snapshot.
- role_daily_metrics_snap: grain (publication date, country, role,
  seniority, work mode); postings_new = published AND first seen by
  SkillSignal the same day.
- skill_daily_metrics_snap: grain (publication date, country, role,
  skill); demand_pct = postings_with_skill / postings_in_group, both
  counted over distinct posting keys (no double counting).
- source_coverage_snap: grain (source, country); freshness keeps
  publication (posted_at), ingestion (first_seen_at) and observation
  (last_seen_at) dates distinct.
"""
from datetime import datetime, timezone


def build_gold_snapshot(spark, target, snapshot_id: int, now: datetime = None) -> dict:
    """Write all four Gold datasets for snapshot_id. Returns row counts."""
    if now is None:
        now = datetime.now(timezone.utc)
    now = now.astimezone(timezone.utc)
    sid = int(snapshot_id)
    postings = target.job_postings_table
    skills = target.job_skills_table
    build_date = now.date().isoformat()

    # 1) job explorer: one row per currently-observed posting
    spark.sql(f"""
      INSERT INTO {target.job_explorer_table}
      REPLACE WHERE snapshot_id = {sid}
      SELECT {sid} AS snapshot_id, posting_key, source, title_raw, country, country_code,
             city, location_area, canonical_role, company_norm, company_raw, seniority,
             work_mode, employment_type, contract_nature, skills, salary_min_raw,
             salary_max_raw, salary_type, salary_currency, salary_currency_assumed,
             salary_period, salary_period_assumed, posted_at, first_seen_at, last_seen_at,
             observation_count, dq_flags, posting_url
      FROM {postings}
    """)

    # 2) role daily metrics (grain: publication date x country x role x seniority x work mode)
    spark.sql(f"""
      INSERT INTO {target.role_metrics_table}
      REPLACE WHERE snapshot_id = {sid}
      SELECT {sid} AS snapshot_id, CAST(posted_at AS DATE) AS metric_date, country_code,
             coalesce(canonical_role, 'unmatched') AS canonical_role, seniority, work_mode,
             count(DISTINCT posting_key) AS postings_observed,
             count(DISTINCT CASE WHEN CAST(first_seen_at AS DATE) = CAST(posted_at AS DATE)
                                  THEN posting_key END) AS postings_new,
             count(DISTINCT coalesce(company_norm, 'unknown')) AS distinct_companies
      FROM {postings}
      WHERE posted_at IS NOT NULL
      GROUP BY 1, 2, 3, 4, 5, 6
    """)

    # 3) skill daily metrics: denominator joined from the (date, country, role) group
    spark.sql(f"""
      INSERT INTO {target.skill_metrics_table}
      REPLACE WHERE snapshot_id = {sid}
      SELECT * FROM (
        WITH grp AS (
          SELECT CAST(posted_at AS DATE) AS metric_date, country_code,
                 coalesce(canonical_role, 'unmatched') AS canonical_role,
                 count(DISTINCT posting_key) AS postings_in_group
          FROM {postings}
          WHERE posted_at IS NOT NULL
          GROUP BY 1, 2, 3
        ),
        sk AS (
          SELECT {sid} AS snapshot_id, CAST(p.posted_at AS DATE) AS metric_date,
                 p.country_code, coalesce(p.canonical_role, 'unmatched') AS canonical_role,
                 s.skill_key, count(DISTINCT s.posting_key) AS postings_with_skill
          FROM {skills} s
          JOIN {postings} p ON s.posting_key = p.posting_key
          WHERE p.posted_at IS NOT NULL
          GROUP BY 1, 2, 3, 4, 5
        )
        SELECT sk.snapshot_id, sk.metric_date, sk.country_code, sk.canonical_role, sk.skill_key,
               sk.postings_with_skill, grp.postings_in_group,
               sk.postings_with_skill / grp.postings_in_group AS demand_pct
        FROM sk JOIN grp
          ON sk.metric_date = grp.metric_date
         AND sk.country_code <=> grp.country_code
         AND sk.canonical_role = grp.canonical_role
      )
    """)

    # 4) source coverage (grain: source x country)
    spark.sql(f"""
      INSERT INTO {target.source_coverage_table}
      REPLACE WHERE snapshot_id = {sid}
      SELECT {sid} AS snapshot_id, source, country_code,
             count(DISTINCT posting_key) AS postings_observed,
             count(DISTINCT CASE WHEN CAST(first_seen_at AS DATE) = DATE '{build_date}'
                                  THEN posting_key END) AS postings_new_in_snapshot,
             count(DISTINCT coalesce(company_norm, 'unknown')) AS distinct_companies,
             count(DISTINCT CASE WHEN size(skills) > 0 THEN posting_key END) AS postings_with_skills,
             count(DISTINCT CASE WHEN size(skills) = 0 THEN posting_key END) AS postings_without_skills,
             count(DISTINCT CASE WHEN salary_type = 'disclosed' THEN posting_key END) AS postings_salary_disclosed,
             count(DISTINCT CASE WHEN salary_type = 'predicted' THEN posting_key END) AS postings_salary_predicted,
             count(DISTINCT CASE WHEN salary_type = 'unknown' THEN posting_key END) AS postings_salary_unknown,
             count(DISTINCT CASE WHEN array_contains(dq_flags, 'SALARY_OUTLIER')
                                  THEN posting_key END) AS postings_salary_excluded_from_stats,
             min(posted_at) AS first_posted_at, max(posted_at) AS last_posted_at,
             max(first_seen_at) AS last_ingested_at, max(last_seen_at) AS last_observed_at
      FROM {postings}
      GROUP BY 1, 2, 3
    """)

    row_counts = {}
    for name, tbl in (("job_explorer", target.job_explorer_table),
                      ("role_daily_metrics", target.role_metrics_table),
                      ("skill_daily_metrics", target.skill_metrics_table),
                      ("source_coverage", target.source_coverage_table)):
        row_counts[name] = spark.sql(
            f"SELECT count(*) AS n FROM {tbl} WHERE snapshot_id = {sid}").first()["n"]
    row_counts["silver_postings"] = spark.table(postings).count()
    return row_counts
