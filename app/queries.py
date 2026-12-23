"""All SkillSignal app SQL, fully parameterized. UI code contains zero SQL.

Snapshot consistency contract:
- Every analytical builder takes ``snapshot_id`` and emits it as a bound
  parameter. The value comes from ``db.resolve_snapshot()`` (resolved once per
  Streamlit run) and is never re-resolved per query.

Injection safety:
- Table and column names come only from ``config`` constants and fixed
  whitelists in this module. User-controlled values are only ever bound as
  parameters (``:name``). Dynamic WHERE clauses are composed from fixed,
  per-filter fragments — never from raw user strings.
"""
import config

# ---------------------------------------------------------------------------
# Snapshot resolution (executed ONCE per Streamlit run by db.resolve_snapshot)
# ---------------------------------------------------------------------------


def current_snapshot():
    """The published snapshot pointer (one row by contract)."""
    sql = (
        "SELECT snapshot_id, published_at, built_at, silver_rows "
        f"FROM {config.T_CURRENT_SNAPSHOT}"
    )
    return sql, {}


# ---------------------------------------------------------------------------
# Market Overview
# ---------------------------------------------------------------------------


def market_overview_coverage(snapshot_id):
    """Per-source, per-country coverage metrics and freshness windows."""
    sql = (
        "SELECT source, country_code, postings_observed, postings_new_in_snapshot, "
        "distinct_companies, postings_with_skills, postings_without_skills, "
        "postings_salary_disclosed, postings_salary_predicted, "
        "postings_salary_unknown, postings_salary_excluded_from_stats, "
        "first_posted_at, last_posted_at, last_ingested_at, last_observed_at "
        f"FROM {config.T_SOURCE_COVERAGE} "
        "WHERE snapshot_id = :snapshot_id "
        "ORDER BY source, country_code"
    )
    return sql, {"snapshot_id": snapshot_id}


def market_publication_trend(snapshot_id):
    sql = (
        "SELECT CAST(posted_at AS DATE) AS posted_date, "
        "COUNT(*) AS postings, COUNT(DISTINCT company_norm) AS companies "
        f"FROM {config.T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id "
        "GROUP BY CAST(posted_at AS DATE) "
        "ORDER BY posted_date"
    )
    return sql, {"snapshot_id": snapshot_id}


def _distribution(column):
    """Fixed-whitelist column distributions over the snapshot's postings."""
    allowed = {
        "country_code": "country_code",
        "canonical_role": "canonical_role",
        "seniority": "seniority",
        "work_mode": "work_mode",
        "employment_type": "employment_type",
        "source": "source",
    }
    if column not in allowed:
        raise ValueError(f"Distribution column not allowed: {column}")

    def build(snapshot_id):
        sql = (
            f"SELECT {allowed[column]} AS value, COUNT(*) AS postings "
            f"FROM {config.T_JOB_EXPLORER} "
            "WHERE snapshot_id = :snapshot_id "
            f"GROUP BY {allowed[column]} "
            f"ORDER BY postings DESC, {allowed[column]} ASC"
        )
        return sql, {"snapshot_id": snapshot_id}

    return build


market_country_distribution = _distribution("country_code")
market_role_distribution = _distribution("canonical_role")
market_seniority_distribution = _distribution("seniority")
market_work_mode_distribution = _distribution("work_mode")
market_employment_distribution = _distribution("employment_type")
market_source_distribution = _distribution("source")


def market_top_skills(snapshot_id, limit=12):
    """Top skills by distinct postings mentioning the skill (snapshot-wide)."""
    sql = (
        "SELECT skill_key, SUM(postings_with_skill) AS postings_with_skill "
        f"FROM {config.T_SKILL_DAILY} "
        "WHERE snapshot_id = :snapshot_id "
        "GROUP BY skill_key "
        "ORDER BY postings_with_skill DESC, skill_key ASC "
        "LIMIT :limit"
    )
    return sql, {"snapshot_id": snapshot_id, "limit": int(limit)}


# ---------------------------------------------------------------------------
# Job Explorer — filters (whitelisted) + server-side pagination
# ---------------------------------------------------------------------------

# The ONLY filter keys the explorer accepts. Values are bound as parameters.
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


def explorer_filter_options(snapshot_id, column):
    """Distinct values for a whitelisted filter column."""
    if column not in _EXPLORER_FILTER_COLUMNS:
        raise ValueError(f"Filter option column not allowed: {column}")
    col = _EXPLORER_FILTER_COLUMNS[column]
    sql = (
        f"SELECT DISTINCT {col} AS value "
        f"FROM {config.T_JOB_EXPLORER} "
        f"WHERE snapshot_id = :snapshot_id AND {col} IS NOT NULL "
        f"ORDER BY value ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


def explorer_city_options(snapshot_id, country=None):
    """Distinct non-null cities, optionally narrowed to one country."""
    sql = (
        f"SELECT DISTINCT city AS value FROM {config.T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id AND city IS NOT NULL"
    )
    params = {"snapshot_id": snapshot_id}
    if country:
        sql += " AND country_code = :country"
        params["country"] = country
    sql += " ORDER BY value ASC"
    return sql, params


def explorer_skill_options(snapshot_id):
    sql = (
        "SELECT DISTINCT skill_key AS value "
        f"FROM {config.T_SKILL_DAILY} "
        "WHERE snapshot_id = :snapshot_id "
        "ORDER BY value ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


def explorer_count(snapshot_id, filters=None):
    filters = dict(filters or {})
    filters["snapshot_id"] = snapshot_id
    where, params = _explorer_where(filters)
    sql = f"SELECT COUNT(*) AS matching FROM {config.T_JOB_EXPLORER} WHERE {where}"
    return sql, params


def explorer_page(snapshot_id, filters=None, limit=15, offset=0):
    filters = dict(filters or {})
    filters["snapshot_id"] = snapshot_id
    where, params = _explorer_where(filters)
    params["limit"] = int(limit)
    params["offset"] = int(offset)
    sql = (
        "SELECT posting_key, source, title_raw, country_code, city, "
        "canonical_role, company_norm, seniority, work_mode, employment_type, "
        "contract_nature, skills, salary_type, salary_min_raw, salary_max_raw, "
        "salary_currency, salary_period, posted_at, posting_url "
        f"FROM {config.T_JOB_EXPLORER} "
        f"WHERE {where} "
        "ORDER BY posted_at DESC, posting_key ASC "
        "LIMIT :limit OFFSET :offset"
    )
    return sql, params


# ---------------------------------------------------------------------------
# Skill Intelligence
# ---------------------------------------------------------------------------


def skill_ranking(snapshot_id):
    """Skills ranked by distinct postings mentioning them (snapshot-wide)."""
    sql = (
        "SELECT skill_key, SUM(postings_with_skill) AS postings_with_skill "
        f"FROM {config.T_SKILL_DAILY} "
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
        f"      FROM {config.T_JOB_EXPLORER} WHERE snapshot_id = :snapshot_id) s1 "
        "JOIN (SELECT posting_key, explode(skills) AS skill "
        f"      FROM {config.T_JOB_EXPLORER} WHERE snapshot_id = :snapshot_id) s2 "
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
        f"      FROM {config.T_JOB_EXPLORER} WHERE snapshot_id = :snapshot_id) d "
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
        f"FROM {config.T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id "
        f"GROUP BY {col} "
        f"ORDER BY {col} ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


# ---------------------------------------------------------------------------
# Salary Intelligence
# ---------------------------------------------------------------------------


def salary_type_counts(snapshot_id):
    """Disclosed / predicted / unknown salary typing over the snapshot."""
    sql = (
        "SELECT salary_type, COUNT(*) AS postings "
        f"FROM {config.T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id "
        "GROUP BY salary_type "
        "ORDER BY salary_type ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


def salary_currency_period_groups(snapshot_id):
    """Currency/period verification table (drives the availability decision).

    Grouping over postings WITH any salary bounds, with the assumption flags
    that determine whether currency and period are verified or assumed.
    """
    sql = (
        "SELECT salary_type, salary_currency, salary_currency_assumed, "
        "salary_period, salary_period_assumed, COUNT(*) AS postings, "
        "MIN(salary_min_raw) AS min_seen, MAX(salary_max_raw) AS max_seen "
        f"FROM {config.T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id "
        "  AND salary_type <> 'unknown' "
        "GROUP BY salary_type, salary_currency, salary_currency_assumed, "
        "  salary_period, salary_period_assumed "
        "ORDER BY salary_type ASC, salary_currency ASC, salary_period ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


def salary_verified_groups(snapshot_id):
    """BENCHMARK-CAPABLE groups only: currency AND period both verified.

    Returns rows only where salary_currency_assumed = false AND
    salary_period_assumed = false. Zero rows means benchmarks must NOT be
    published — the page shows the informative unavailable state instead.
    """
    sql = (
        "SELECT salary_currency, salary_period, COUNT(*) AS postings, "
        "MIN(salary_min_raw) AS min_salary, MAX(salary_max_raw) AS max_salary, "
        "ROUND(AVG(salary_min_raw), 2) AS avg_min, ROUND(AVG(salary_max_raw), 2) AS avg_max "
        f"FROM {config.T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id "
        "  AND salary_type = 'disclosed' "
        "  AND salary_currency_assumed = false "
        "  AND salary_period_assumed = false "
        "  AND NOT array_contains(dq_flags, 'SALARY_OUTLIER') "
        "GROUP BY salary_currency, salary_period "
        "ORDER BY salary_currency ASC, salary_period ASC"
    )
    return sql, {"snapshot_id": snapshot_id}


def salary_excluded_count(snapshot_id):
    """Postings flagged SALARY_OUTLIER (excluded from statistics, kept+flagged)."""
    sql = (
        "SELECT COUNT(*) AS excluded "
        f"FROM {config.T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id "
        "  AND array_contains(dq_flags, 'SALARY_OUTLIER')"
    )
    return sql, {"snapshot_id": snapshot_id}


# ---------------------------------------------------------------------------
# Data Coverage & Methodology
# ---------------------------------------------------------------------------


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
        f"FROM {config.T_JOB_EXPLORER} "
        "WHERE snapshot_id = :snapshot_id"
    )
    return sql, {"snapshot_id": snapshot_id}
