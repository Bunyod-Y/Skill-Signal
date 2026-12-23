"""Atomic Gold snapshot publication (Phase 7).

Flow (docs/data-contracts.md section 10):
register (status=building) -> build -> validate -> on any failure:
registry status=failed, the current_snapshot pointer is UNTOUCHED and the
previous published snapshot keeps serving; on success: status=validated,
atomic pointer update (INSERT OVERWRITE of the one-row current_snapshot),
status=published with published_at.

Retrying with the same snapshot_id is an idempotent rebuild (REPLACE WHERE
+ registry MERGE on snapshot_id). No automatic retention/deletion of old
snapshots. run_id is always recorded in the registry.
"""
import json
from datetime import datetime, timezone

from gold.builder import build_gold_snapshot

QUARANTINE_RATE_LIMIT = 0.20


class GoldPublicationFailed(RuntimeError):
    """Raised when a snapshot fails validation; the checks dict is attached."""

    def __init__(self, checks):
        failed = sorted(n for n, c in checks.items() if not c["passed"])
        super().__init__(f"gold publication failed; failed checks: {failed}")
        self.checks = checks


def _iso(dt) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _sql_str(s) -> str:
    return str(s).replace("'", "''")


def _sql_json(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).replace("'", "''")


def _register_snapshot(spark, target, snapshot_id, run_id, built_at):
    spark.sql(f"""
      MERGE INTO {target.registry_table} t
      USING (SELECT CAST({int(snapshot_id)} AS BIGINT) AS snapshot_id,
                    '{_sql_str(run_id)}' AS run_id,
                    CAST('{_iso(built_at)}' AS TIMESTAMP) AS built_at) s
      ON t.snapshot_id = s.snapshot_id
      WHEN MATCHED THEN UPDATE SET t.run_id = s.run_id, t.status = 'building',
        t.built_at = s.built_at, t.published_at = NULL, t.checks = NULL, t.row_counts = NULL
      WHEN NOT MATCHED THEN INSERT
        (snapshot_id, run_id, status, built_at, published_at, checks, row_counts)
      VALUES (s.snapshot_id, s.run_id, 'building', s.built_at, NULL, NULL, NULL)
    """)


def _finish_registry(spark, target, snapshot_id, status, checks, row_counts, published_at):
    pub = f"CAST('{_iso(published_at)}' AS TIMESTAMP)" if published_at else "NULL"
    spark.sql(f"""
      MERGE INTO {target.registry_table} t
      USING (SELECT CAST({int(snapshot_id)} AS BIGINT) AS snapshot_id) s
      ON t.snapshot_id = s.snapshot_id
      WHEN MATCHED THEN UPDATE SET t.status = '{status}', t.published_at = {pub},
        t.checks = parse_json('{_sql_json(checks)}'),
        t.row_counts = parse_json('{_sql_json(row_counts)}')
    """)


def _update_pointer(spark, target, snapshot_id, built_at, published_at, silver_rows):
    # INSERT OVERWRITE on an unpartitioned table = atomic full replacement of
    # the single pointer row.
    spark.sql(f"""
      INSERT OVERWRITE {target.current_snapshot_table}
      SELECT CAST({int(snapshot_id)} AS BIGINT),
             CAST('{_iso(published_at)}' AS TIMESTAMP),
             CAST('{_iso(built_at)}' AS TIMESTAMP),
             CAST({int(silver_rows)} AS INT)
    """)


def validate_snapshot(spark, target, snapshot_id) -> dict:
    """Gate checks for one built snapshot. Each entry: {passed, detail}."""
    sid = int(snapshot_id)
    postings = target.job_postings_table
    skills = target.job_skills_table
    je = target.job_explorer_table
    role = target.role_metrics_table
    skm = target.skill_metrics_table
    cov = target.source_coverage_table

    checks = {}

    def add(name, passed, detail):
        checks[name] = {"passed": bool(passed), "detail": detail}

    silver_rows = spark.table(postings).count()
    add("silver_non_empty", silver_rows > 0, f"silver postings = {silver_rows}")

    e_rows = spark.sql(f"SELECT count(*) AS n FROM {je} WHERE snapshot_id = {sid}").first()["n"]
    add("explorer_count_matches_silver", e_rows == silver_rows,
        f"explorer {e_rows} vs silver {silver_rows}")

    dups = spark.sql(f"""
      SELECT count(*) AS n FROM (
        SELECT posting_key FROM {je} WHERE snapshot_id = {sid}
        GROUP BY posting_key HAVING count(*) > 1
      )
    """).first()["n"]
    add("explorer_keys_unique", dups == 0, f"duplicate posting_keys = {dups}")

    missing = spark.sql(f"""
      SELECT count(*) AS n FROM {postings} p
      LEFT ANTI JOIN (SELECT posting_key FROM {je} WHERE snapshot_id = {sid}) g
      ON p.posting_key = g.posting_key
    """).first()["n"]
    extra = spark.sql(f"""
      SELECT count(*) AS n FROM (SELECT posting_key FROM {je} WHERE snapshot_id = {sid}) g
      LEFT ANTI JOIN (SELECT posting_key FROM {postings}) p
      ON g.posting_key = p.posting_key
    """).first()["n"]
    add("posting_keys_1to1", missing == 0 and extra == 0,
        f"missing_from_gold = {missing}, not_in_silver = {extra}")

    role_sum = spark.sql(f"""
      SELECT coalesce(sum(postings_observed), 0) AS n FROM {role} WHERE snapshot_id = {sid}
    """).first()["n"]
    add("role_metrics_sum_matches_silver", int(role_sum) == silver_rows,
        f"sum(postings_observed) = {role_sum} vs silver {silver_rows}")

    skill_diff = spark.sql(f"""
      SELECT count(*) AS n FROM (
        SELECT skill_key FROM (
          WITH gold_sk AS (
            SELECT skill_key, sum(postings_with_skill) AS c
            FROM {skm} WHERE snapshot_id = {sid} GROUP BY skill_key
          ),
          silver_sk AS (
            SELECT skill_key, count(DISTINCT posting_key) AS c
            FROM {skills} GROUP BY skill_key
          )
          SELECT skill_key, c FROM gold_sk
          UNION ALL
          SELECT skill_key, c FROM silver_sk
        ) u
        GROUP BY skill_key HAVING count(*) != 2 OR min(c) != max(c)
      )
    """).first()["n"]
    add("skill_counts_match_silver", int(skill_diff) == 0,
        f"mismatched skill_keys = {skill_diff}")

    bad_pct = spark.sql(f"""
      SELECT count(*) AS n FROM {skm} WHERE snapshot_id = {sid}
        AND (demand_pct IS NULL OR demand_pct < 0 OR demand_pct > 1 OR postings_in_group <= 0)
    """).first()["n"]
    add("demand_pct_in_range", int(bad_pct) == 0, f"violations = {bad_pct}")

    cov_row = spark.sql(f"""
      SELECT coalesce(sum(postings_observed), 0) AS obs,
             coalesce(sum(postings_salary_disclosed), 0) AS disc,
             coalesce(sum(postings_salary_predicted), 0) AS pred,
             coalesce(sum(postings_salary_unknown), 0) AS unk,
             coalesce(sum(postings_with_skills), 0) AS wsk,
             coalesce(sum(postings_without_skills), 0) AS wsk_not
      FROM {cov} WHERE snapshot_id = {sid}
    """).first()
    add("source_coverage_sum_matches_silver", int(cov_row["obs"]) == silver_rows,
        f"sum(postings_observed) = {cov_row['obs']} vs silver {silver_rows}")
    add("salary_type_counts_sum",
        int(cov_row["disc"] + cov_row["pred"] + cov_row["unk"]) == silver_rows,
        f"disclosed {cov_row['disc']} + predicted {cov_row['pred']} + unknown {cov_row['unk']} vs silver {silver_rows}")
    add("skill_coverage_counts_sum",
        int(cov_row["wsk"] + cov_row["wsk_not"]) == silver_rows,
        f"with_skills {cov_row['wsk']} + without_skills {cov_row['wsk_not']} vs silver {silver_rows}")

    q_rows = spark.table(target.quarantine_table).count()
    denom = q_rows + silver_rows
    rate = (q_rows / denom) if denom else 0.0
    add("quarantine_rate_within_limit", rate <= QUARANTINE_RATE_LIMIT,
        f"quarantine {q_rows} / (quarantine + silver {denom}) = {rate:.3f} (limit {QUARANTINE_RATE_LIMIT})")

    bench = spark.sql(f"""
      SELECT count(DISTINCT concat_ws('|', country_code, salary_currency, salary_period)) AS groups,
             count(*) AS eligible
      FROM {je} WHERE snapshot_id = {sid}
        AND salary_currency_assumed = false AND salary_period_assumed = false
        AND salary_type = 'disclosed'
        AND NOT array_contains(dq_flags, 'SALARY_OUTLIER')
        AND salary_min_raw IS NOT NULL AND salary_max_raw IS NOT NULL
    """).first()
    # Informational: salary benchmarks become available only for verified
    # currency + salary-period groups. Zero today = explicit unavailability,
    # never fabricated statistics.
    checks["salary_benchmarks_eligible"] = {
        "passed": True,
        "detail": f"verified disclosed postings = {bench['eligible']}, groups = {bench['groups']}",
    }
    return checks


def _post_publish_verification(spark, target, snapshot_id, silver_rows):
    """Verify the published state actually serves the new snapshot."""
    sid = int(snapshot_id)
    cur = spark.table(target.current_snapshot_table).first()
    pointer_ok = cur is not None and cur["snapshot_id"] == sid
    view_rows = spark.table(target.job_explorer_view).count()
    mo = spark.table(target.market_overview_view).collect()
    market_ok = len(mo) == 1 and int(mo[0]["postings_total"]) == silver_rows
    verified_groups = spark.sql(f"""
      SELECT count(*) AS n FROM (
        SELECT country_code, salary_currency, salary_period
        FROM {target.job_explorer_table} WHERE snapshot_id = {sid}
          AND salary_currency_assumed = false AND salary_period_assumed = false
          AND salary_type = 'disclosed'
          AND NOT array_contains(dq_flags, 'SALARY_OUTLIER')
          AND salary_min_raw IS NOT NULL AND salary_max_raw IS NOT NULL
        GROUP BY country_code, salary_currency, salary_period
      )
    """).first()["n"]
    bench_rows = spark.table(target.salary_benchmarks_view).count()
    post = {
        "pointer_updated": bool(pointer_ok),
        "explorer_view_rows": view_rows,
        "explorer_view_matches_silver": view_rows == silver_rows,
        "market_overview_single_row": bool(market_ok),
        "salary_benchmark_rows": bench_rows,
        "verified_salary_groups": verified_groups,
        "salary_benchmarks_consistent": bench_rows == verified_groups,
    }
    if not all(v for v in post.values() if isinstance(v, bool)):
        raise RuntimeError(f"post-publish verification failed: {post}")
    return post


def _snapshot_row_counts(spark, target, snapshot_id):
    sid = int(snapshot_id)
    row_counts = {
        name: spark.sql(f"SELECT count(*) AS n FROM {tbl} WHERE snapshot_id = {sid}").first()["n"]
        for name, tbl in (("job_explorer", target.job_explorer_table),
                          ("role_daily_metrics", target.role_metrics_table),
                          ("skill_daily_metrics", target.skill_metrics_table),
                          ("source_coverage", target.source_coverage_table))
    }
    row_counts["silver_postings"] = spark.table(target.job_postings_table).count()
    return row_counts


def validate_and_publish(spark, target, snapshot_id, run_id=None, built_at=None, validator=None):
    """Validate the built snapshot; publish only if every check passes.

    validator: injectable validator (spark, target, snapshot_id) -> checks
    dict, used ONLY by tests to force a publication failure.
    """
    if built_at is None:
        built_at = datetime.now(timezone.utc)
    checks = (validator or validate_snapshot)(spark, target, snapshot_id)
    row_counts = _snapshot_row_counts(spark, target, snapshot_id)
    ok = all(c["passed"] for c in checks.values())
    if not ok:
        _finish_registry(spark, target, snapshot_id, "failed", checks, row_counts, None)
        raise GoldPublicationFailed(checks)
    _finish_registry(spark, target, snapshot_id, "validated", checks, row_counts, None)
    published_at = datetime.now(timezone.utc)
    _update_pointer(spark, target, snapshot_id, built_at, published_at,
                    row_counts["silver_postings"])
    _finish_registry(spark, target, snapshot_id, "published", checks, row_counts, published_at)
    post = _post_publish_verification(spark, target, snapshot_id,
                                      row_counts["silver_postings"])
    return {"snapshot_id": int(snapshot_id), "run_id": run_id,
            "built_at": built_at, "published_at": published_at,
            "status": "published", "checks": checks, "row_counts": row_counts,
            "post_publish": post}


def run_gold_publication(spark, target, snapshot_id=None, now=None, run_id=None, validator=None):
    """Full flow: register -> build -> validate -> atomic publish.

    snapshot_id: None = derived from `now` (unix epoch seconds).
    now: injectable clock for tests; None = current UTC time.
    Returns a result dict; raises GoldPublicationFailed on validation
    failure (pointer untouched, previous snapshot keeps serving).
    """
    if now is None:
        now = datetime.now(timezone.utc)
    now = now.astimezone(timezone.utc)
    sid = int(snapshot_id) if snapshot_id is not None else int(now.timestamp())
    run_id = run_id or f"gold-build-{sid}"
    _register_snapshot(spark, target, sid, run_id, now)

    silver_rows = spark.table(target.job_postings_table).count()
    if silver_rows == 0:
        checks = {"silver_non_empty": {"passed": False,
                                        "detail": "silver has 0 postings; nothing to publish"}}
        row_counts = {"silver_postings": 0}
        _finish_registry(spark, target, sid, "failed", checks, row_counts, None)
        return {"snapshot_id": sid, "run_id": run_id, "built_at": now,
                "published_at": None, "status": "failed", "checks": checks,
                "row_counts": row_counts, "post_publish": None}

    build_row_counts = build_gold_snapshot(spark, target, sid, now)
    result = validate_and_publish(spark, target, sid, run_id=run_id,
                                  built_at=now, validator=validator)
    result["build_row_counts"] = build_row_counts
    return result
