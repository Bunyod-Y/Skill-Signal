"""Snapshot-bound Gold queries used by the standalone v2 deployment.

The builders here follow app/queries.py. Databricks packages app_v2 as its
own source root, so the v2 runtime carries the builders it uses.
"""

GOLD_SCHEMA = "skillsignal.gold"
T_CURRENT_SNAPSHOT = f"{GOLD_SCHEMA}.current_snapshot"
T_JOB_EXPLORER = f"{GOLD_SCHEMA}.job_explorer_snap"
T_SKILL_DAILY = f"{GOLD_SCHEMA}.skill_daily_metrics_snap"
T_SOURCE_COVERAGE = f"{GOLD_SCHEMA}.source_coverage_snap"


def current_snapshot():
    """The published snapshot pointer (one row by contract)."""
    sql = (
        "SELECT snapshot_id, published_at, built_at, silver_rows "
        f"FROM {T_CURRENT_SNAPSHOT}"
    )
    return sql, {}


def market_overview_coverage(snapshot_id):
    """Per-source, per-country coverage metrics and freshness windows."""
    sql = (
        "SELECT source, country_code, postings_observed, postings_new_in_snapshot, "
        "distinct_companies, postings_with_skills, postings_without_skills, "
        "postings_salary_disclosed, postings_salary_predicted, "
        "postings_salary_unknown, postings_salary_excluded_from_stats, "
        "first_posted_at, last_posted_at, last_ingested_at, last_observed_at "
        f"FROM {T_SOURCE_COVERAGE} "
        "WHERE snapshot_id = :snapshot_id "
        "ORDER BY source, country_code"
    )
    return sql, {"snapshot_id": snapshot_id}


def market_publication_trend(snapshot_id):
    sql = (
        "SELECT CAST(posted_at AS DATE) AS posted_date, "
        "COUNT(*) AS postings, COUNT(DISTINCT company_norm) AS companies "
        f"FROM {T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id "
        "GROUP BY CAST(posted_at AS DATE) "
        "ORDER BY posted_date"
    )
    return sql, {"snapshot_id": snapshot_id}


_EXPLORER_FILTER_COLUMNS = {
    "country": "country_code",
    "city": "city",
    "role": "canonical_role",
    "seniority": "seniority",
    "work_mode": "work_mode",
    "employment_type": "employment_type",
    "contract_nature": "contract_nature",
    "source": "source",
    "salary_type": "salary_type",
}


def _explorer_where(filters):
    """Compose the WHERE fragment from fixed per-filter templates.

    Returns (where_sql, params). Unknown filter keys are rejected — user
    input never reaches the SQL text itself, only bound parameter values.
    """
    clauses = ["snapshot_id = :snapshot_id"]
    params = {"snapshot_id": filters["snapshot_id"]}

    search = (filters.get("search") or "").strip()
    if search:
        params["search"] = "%" + search.lower() + "%"
        clauses.append(
            "(LOWER(title_raw) LIKE :search "
            "OR LOWER(company_norm) LIKE :search "
            "OR LOWER(company_raw) LIKE :search)"
        )

    for key, column in _EXPLORER_FILTER_COLUMNS.items():
        value = filters.get(key)
        if value:
            params[key] = value
            clauses.append(f"{column} = :{key}")

    skill = filters.get("skill")
    if skill:
        params["skill"] = skill
        clauses.append("array_contains(skills, :skill)")

    date_from = filters.get("date_from")
    if date_from:
        params["date_from"] = str(date_from)
        clauses.append("CAST(posted_at AS DATE) >= :date_from")

    date_to = filters.get("date_to")
    if date_to:
        params["date_to"] = str(date_to)
        clauses.append("CAST(posted_at AS DATE) <= :date_to")

    return " AND ".join(clauses), params


def explorer_city_options(snapshot_id, country=None):
    """Distinct non-null cities, optionally narrowed to one country."""
    sql = (
        f"SELECT DISTINCT city AS value FROM {T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id AND city IS NOT NULL"
    )
    params = {"snapshot_id": snapshot_id}
    if country:
        sql += " AND country_code = :country"
        params["country"] = country
    sql += " ORDER BY value ASC"
    return sql, params


def skill_ranking(snapshot_id):
    """Skills ranked by distinct postings mentioning them (snapshot-wide)."""
    sql = (
        "SELECT skill_key, SUM(postings_with_skill) AS postings_with_skill "
        f"FROM {T_SKILL_DAILY} "
        "WHERE snapshot_id = :snapshot_id "
        "GROUP BY skill_key "
        "ORDER BY postings_with_skill DESC, skill_key ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


def skill_cooccurrence(snapshot_id, limit=20):
    """Skill pairs appearing in the same posting, by co-posting count."""
    sql = (
        "SELECT s1.skill AS skill_1, s2.skill AS skill_2, "
        "COUNT(DISTINCT s1.posting_key) AS postings_together "
        "FROM (SELECT posting_key, explode(skills) AS skill "
        f"      FROM {T_JOB_EXPLORER} WHERE snapshot_id = :snapshot_id) s1 "
        "JOIN (SELECT posting_key, explode(skills) AS skill "
        f"      FROM {T_JOB_EXPLORER} WHERE snapshot_id = :snapshot_id) s2 "
        "  ON s1.posting_key = s2.posting_key AND s1.skill < s2.skill "
        "GROUP BY s1.skill, s2.skill "
        "ORDER BY postings_together DESC, skill_1, skill_2 "
        "LIMIT :limit"
    )
    return sql, {"snapshot_id": snapshot_id, "limit": int(limit)}


def skills_by_dimension(snapshot_id, dimension):
    """Per (dimension value, skill) distinct-posting counts for comparisons.

    dimension is whitelisted to 'country_code' or 'canonical_role'. Computed
    by exploding job_explorer_snap.skills directly (skill_daily_metrics_snap
    has no posting-level key).
    """
    allowed = {"country_code": "country_code", "canonical_role": "canonical_role"}
    if dimension not in allowed:
        raise ValueError(f"Comparison dimension not allowed: {dimension}")
    col = allowed[dimension]
    sql = (
        f"SELECT d.{col} AS dim_value, d.skill AS skill_key, "
        "COUNT(DISTINCT d.posting_key) AS postings_with_skill "
        f"FROM (SELECT posting_key, explode(skills) AS skill, {col} "
        f"      FROM {T_JOB_EXPLORER} WHERE snapshot_id = :snapshot_id) d "
        f"GROUP BY d.{col}, d.skill "
        f"ORDER BY d.{col} ASC, postings_with_skill DESC, d.skill ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


def dimension_totals(snapshot_id, dimension):
    """Total postings per whitelisted dimension value (denominators)."""
    allowed = {"country_code": "country_code", "canonical_role": "canonical_role"}
    if dimension not in allowed:
        raise ValueError(f"Totals dimension not allowed: {dimension}")
    col = allowed[dimension]
    sql = (
        f"SELECT {col} AS dim_value, COUNT(*) AS postings "
        f"FROM {T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id "
        f"GROUP BY {col} "
        f"ORDER BY {col} ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


def coverage_unknowns(snapshot_id):
    """Data-driven known-limitation counts for the methodology page."""
    sql = (
        "SELECT "
        "COUNT(*) AS postings_total, "
        "SUM(CASE WHEN seniority = 'unknown' THEN 1 ELSE 0 END) AS seniority_unknown, "
        "SUM(CASE WHEN work_mode = 'unknown' THEN 1 ELSE 0 END) AS work_mode_unknown, "
        "SUM(CASE WHEN employment_type = 'unknown' THEN 1 ELSE 0 END) AS employment_unknown, "
        "SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END) AS city_missing, "
        "SUM(CASE WHEN size(skills) = 0 THEN 1 ELSE 0 END) AS skills_empty, "
        "SUM(CASE WHEN array_contains(dq_flags, 'LOCATION_VAGUE') THEN 1 ELSE 0 END) AS location_vague "
        f"FROM {T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id"
    )
    return sql, {"snapshot_id": snapshot_id}
