"""One read-only connection per batch of cache misses. Reuse the MVP's pure builders."""

import json
import os
import sys
from contextlib import ExitStack, contextmanager
from pathlib import Path
from threading import RLock

from cachetools import TTLCache

ROOT = Path(__file__).resolve().parent
# Release staging includes just config.py and queries.py in legacy/.
sys.path.insert(
    0, str(ROOT / "legacy" if (ROOT / "legacy").exists() else ROOT.parent / "app")
)
import config
import queries as q

JOBS = config.T_JOB_EXPLORER
SORT = {
    "newest": "posted_at DESC",
    "oldest": "posted_at ASC",
    "title": "lower(title_raw)",
    "company": "company_norm NULLS LAST",
}
DIMENSIONS = {k: v for k, v in q._EXPLORER_FILTER_COLUMNS.items() if k != "city"}
_cache = TTLCache(maxsize=256, ttl=config.CACHE_TTL_SECONDS)
_lock = RLock()


def connect():
    from databricks import sql
    from databricks.sdk.core import Config

    path = os.environ["DATABRICKS_HTTP_PATH"]
    cfg = Config()
    return sql.connect(
        server_hostname=cfg.host.removeprefix("https://").rstrip("/"),
        http_path=path,
        credentials_provider=lambda: cfg.authenticate,
        _use_arrow_native_complex_types=False,
    )


@contextmanager
def batch():
    with ExitStack() as stack:
        cursor = None

        def fetch(query):
            nonlocal cursor
            sql, params = query
            if not sql.startswith("SELECT ") or (
                params and "snapshot_id" not in params
            ):
                raise ValueError("Expected a read-only query")
            key = (sql, tuple(sorted(params.items())))
            if params:
                with _lock:
                    if key in _cache:
                        return _cache[key]
            if cursor is None:
                conn = stack.enter_context(connect())
                cursor = stack.enter_context(conn.cursor())
            cursor.execute(sql, parameters=params)
            rows = [row.asDict() for row in cursor.fetchall()]
            if params:
                with _lock:
                    _cache[key] = rows
            return rows

        yield fetch


def pointer():
    with batch() as fetch:
        [row] = fetch(q.current_snapshot())
        return row


def summary(sid):
    # Distinct employers across sources. The explorer grain is one row per posting.
    facets = ", ".join(
        f"to_json(array_sort(collect_set({col}))) AS opt_{key}"
        for key, col in DIMENSIONS.items()
    )
    with batch() as fetch:

        def run(sql):
            return fetch((sql, {"snapshot_id": sid}))

        [stats] = run(f"""SELECT count(distinct company_norm) AS companies,
            count_if(work_mode='remote') AS remote, {facets}
            FROM {JOBS} WHERE snapshot_id=:snapshot_id""")
        groups = run(f"""SELECT canonical_role AS role, country_code AS country, seniority,
              work_mode, employment_type, count(*) AS postings
              FROM {JOBS} WHERE snapshot_id=:snapshot_id
              GROUP BY canonical_role, country_code, seniority, work_mode, employment_type""")
        return {
            "companies": stats["companies"],
            "remote": stats["remote"],
            "options": {k: json.loads(stats["opt_" + k]) for k in DIMENSIONS},
            "groups": groups,
            "coverage": fetch(q.market_overview_coverage(sid)),
            "ranking": fetch(q.skill_ranking(sid)),
        }


def analytics(sid):
    with batch() as fetch:
        return {
            "trend": fetch(q.market_publication_trend(sid)),
            "pairs": fetch(q.skill_cooccurrence(sid)),
        }


def compare(sid, dimension):
    with batch() as fetch:
        return {
            "skills": fetch(q.skills_by_dimension(sid, dimension)),
            "totals": fetch(q.dimension_totals(sid, dimension)),
        }


def cities(sid, country):
    with batch() as fetch:
        return [r["value"] for r in fetch(q.explorer_city_options(sid, country))]


def unknowns(sid):
    with batch() as fetch:
        return fetch(q.coverage_unknowns(sid))[0]


def job_query(sid, filters, count=False):
    values = filters.model_dump(exclude_none=True)
    where, params = q._explorer_where({**values, "snapshot_id": sid, "search": None})
    for key, expression in {
        "title": "title_raw",
        "company": "coalesce(company_raw, company_norm)",
        "search": "concat_ws(' ', title_raw, company_raw, company_norm, array_join(skills, ' '))",
    }.items():
        if values.get(key):
            where += f" AND contains(lower({expression}), :{key})"
            params[key] = values[key].lower()
    if count:
        return f"SELECT count(*) AS matching FROM {JOBS} WHERE {where}", params
    params.update(limit=filters.size, offset=(filters.page - 1) * filters.size)
    sql = f"""SELECT posting_key, source, title_raw, country_code, city, canonical_role,
        coalesce(company_raw,company_norm) AS company, seniority, work_mode, employment_type,
        contract_nature, to_json(skills) AS skills, salary_type, salary_min_raw, salary_max_raw,
        salary_currency, salary_period, salary_currency_assumed, salary_period_assumed,
        array_contains(dq_flags,'SALARY_OUTLIER') AS excluded, posted_at, posting_url
        FROM {JOBS} WHERE {where}
        ORDER BY {SORT[filters.sort]}, posting_key ASC LIMIT :limit OFFSET :offset"""
    return sql, params


def jobs(sid, filters):
    with batch() as fetch:
        total = fetch(job_query(sid, filters, True))[0]["matching"]
        rows = fetch(job_query(sid, filters)) if total else []
        return {
            "total": total,
            "items": [
                {**row, "skills": json.loads(row["skills"] or "[]")} for row in rows
            ],
        }


def salaries(sid):
    # Mirror the contract of v_salary_benchmarks using the authorized snap table.
    sql = f"""SELECT country_code, coalesce(canonical_role,'unmatched') AS role,
      salary_currency, salary_period, count(*) AS postings,
      min(salary_min_raw) AS min_salary, max(salary_max_raw) AS max_salary,
      avg(salary_min_raw) AS avg_min, avg(salary_max_raw) AS avg_max,
      percentile_cont(0.5) WITHIN GROUP (ORDER BY salary_min_raw) AS median_min,
      percentile_cont(0.5) WITHIN GROUP (ORDER BY salary_max_raw) AS median_max
      FROM {JOBS} WHERE snapshot_id=:snapshot_id AND salary_type='disclosed'
      AND salary_currency_assumed=false AND salary_period_assumed=false
      AND salary_currency IS NOT NULL AND salary_period IS NOT NULL
      AND NOT array_contains(dq_flags, 'SALARY_OUTLIER')
      AND salary_min_raw>0 AND salary_max_raw>=salary_min_raw
      GROUP BY country_code, coalesce(canonical_role,'unmatched'), salary_currency, salary_period
      ORDER BY country_code, role, salary_currency, salary_period"""
    # Counts only for unverified and predicted groups. Never compute their bounds.
    groups = f"""SELECT salary_type, salary_currency, salary_currency_assumed,
        salary_period, salary_period_assumed, count(*) AS postings
        FROM {JOBS} WHERE snapshot_id=:snapshot_id AND salary_type <> 'unknown'
        GROUP BY salary_type, salary_currency, salary_currency_assumed,
            salary_period, salary_period_assumed
        ORDER BY salary_type, salary_currency, salary_period"""
    with batch() as fetch:
        return {
            "groups": fetch((groups, {"snapshot_id": sid})),
            "verified": fetch((sql, {"snapshot_id": sid})),
        }
