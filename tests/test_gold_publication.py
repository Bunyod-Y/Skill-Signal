"""Isolated tests for Silver -> Gold snapshot publication (Phase 7).

Runs entirely against the skillsignal.test schema (mirrors + test-pinned
views) with synthetic fixture payloads only: no external requests, no
credentials, no production tables touched or modified. Production Gold
tables and the production registry must stay empty while these run
(asserted at the start and in test_schema_enforcement, together with
production Silver/Bronze row counts being unchanged).

Scenarios covered:
  1. initial publication + full metric semantics (GL-A)
  2. independent Silver->Gold metric accuracy crosscheck (GL-B)
  3. retry idempotency with the same snapshot_id       (GL-C)
  4. new snapshot supersedes; old snapshot rows retained;
     verified salary group enables benchmarks          (GL-D)
  5. forced validation failure keeps the previous published
     snapshot serving                                  (GL-E)
  6. empty Silver fails explicitly, pointer untouched  (GL-F)
  7. schema enforcement + production isolation         (GL-G)
"""
import json
import traceback
from datetime import datetime, timezone

from pyspark.sql import functions as F

from gold.publisher import GoldPublicationFailed, run_gold_publication, validate_snapshot
from ingestion.config import gold_target_for, silver_target_for
from ingestion.hashing import payload_hash
from tests import fixtures
from transformations.silver_loader import run_silver_load

TEST = "skillsignal.test"
SILVER = silver_target_for("test")
GOLD = gold_target_for("test")

# Deterministic snapshot ids (arbitrary distinct BIGINTs, epoch-like)
S1 = 1797979200  # 2026-12-21T12:00Z
S2 = 1798063200  # 2026-12-22T11:20Z... just a distinct constant
S3 = 1798063300
S4 = 1798063400

GOLD_COLUMNS = {
    "job_explorer_snap": ["snapshot_id", "posting_key", "source", "title_raw", "country",
        "country_code", "city", "location_area", "canonical_role", "company_norm",
        "company_raw", "seniority", "work_mode", "employment_type", "contract_nature",
        "skills", "salary_min_raw", "salary_max_raw", "salary_type", "salary_currency",
        "salary_currency_assumed", "salary_period", "salary_period_assumed", "posted_at",
        "first_seen_at", "last_seen_at", "observation_count", "dq_flags", "posting_url"],
    "role_daily_metrics_snap": ["snapshot_id", "metric_date", "country_code", "canonical_role",
        "seniority", "work_mode", "postings_observed", "postings_new", "distinct_companies"],
    "skill_daily_metrics_snap": ["snapshot_id", "metric_date", "country_code", "canonical_role",
        "skill_key", "postings_with_skill", "postings_in_group", "demand_pct"],
    "source_coverage_snap": ["snapshot_id", "source", "country_code", "postings_observed",
        "postings_new_in_snapshot", "distinct_companies", "postings_with_skills",
        "postings_without_skills", "postings_salary_disclosed", "postings_salary_predicted",
        "postings_salary_unknown", "postings_salary_excluded_from_stats", "first_posted_at",
        "last_posted_at", "last_ingested_at", "last_observed_at"],
    "current_snapshot": ["snapshot_id", "published_at", "built_at", "silver_rows"],
}


def utc(y, mo, d, h=0, mi=0):
    return datetime(y, mo, d, h, mi, tzinfo=timezone.utc)


def N(dt):
    """Aware -> naive for comparison with Spark-collected timestamps."""
    return dt.replace(tzinfo=None)


def _clean(spark):
    """Full test-env reset: Bronze, Silver, metadata mirrors and Gold mirrors."""
    for t in ["bronze_adzuna_jobs", "job_postings", "job_postings_history",
              "job_skills", "quarantine_job_postings", "posting_observations",
              "job_explorer_snap", "role_daily_metrics_snap", "skill_daily_metrics_snap",
              "source_coverage_snap", "current_snapshot", "snapshot_registry"]:
        spark.sql(f"DELETE FROM {TEST}.{t}")


def _ensure_dictionaries(spark):
    for t in ("role_aliases", "skill_dictionary"):
        try:
            n = spark.table(f"{TEST}.{t}").count()
        except Exception:
            spark.sql(f"CREATE TABLE IF NOT EXISTS {TEST}.{t} LIKE skillsignal.metadata.{t}")
            n = 0
        if n == 0:
            spark.sql(f"INSERT INTO {TEST}.{t} SELECT * FROM skillsignal.metadata.{t}")


def _insert_envelopes(spark, run_id, jobs, ingested_at, country="gb"):
    ctx = json.dumps({"country": country, "role_alias": "data engineer",
                      "page": 1, "rpp": 50, "max_days_old": 7})
    rows = [(run_id, "adzuna", ingested_at, ctx, json.dumps(j), payload_hash(j))
            for j in jobs]
    df = spark.createDataFrame(
        rows, "run_id STRING, source STRING, ingested_at TIMESTAMP, "
              "request_context STRING, payload STRING, payload_hash STRING")
    df = (df.withColumn("request_context", F.parse_json("request_context"))
            .withColumn("payload", F.parse_json("payload")))
    df.write.mode("append").saveAsTable(f"{TEST}.bronze_adzuna_jobs")


def _run_silver(spark, now, run_id=None):
    return run_silver_load(spark, SILVER, run_id=run_id, now=now)


def _rows(spark, table, where="1=1", order=None):
    q = f"SELECT * FROM {TEST}.{table} WHERE {where}"
    if order:
        q += f" ORDER BY {order}"
    return [r.asDict() for r in spark.sql(q).collect()]


def _cnt(spark, table, where="1=1"):
    return spark.sql(f"SELECT count(*) AS n FROM {TEST}.{table} WHERE {where}").first()["n"]


def _registry(spark):
    q = f"""SELECT snapshot_id, run_id, status, built_at, published_at,
                   cast(checks AS STRING) AS checks_json,
                   cast(row_counts AS STRING) AS counts_json
            FROM {TEST}.snapshot_registry ORDER BY snapshot_id"""
    return [r.asDict() for r in spark.sql(q).collect()]


def _pointer(spark):
    r = spark.sql(f"SELECT snapshot_id FROM {TEST}.current_snapshot").collect()
    return r[0]["snapshot_id"] if r else None


def _gold_fingerprint(spark, sid):
    """Full Gold-state fingerprint for one snapshot (retry idempotency)."""
    ex = sorted((r["posting_key"], r["company_norm"], r["seniority"], r["salary_type"],
                 r["observation_count"], tuple(r["skills"]), tuple(r["dq_flags"]))
                for r in _rows(spark, "job_explorer_snap", f"snapshot_id = {sid}"))
    role = sorted(tuple(str(v) for v in r.asDict().values())
                  for r in spark.sql(f"SELECT * FROM {TEST}.role_daily_metrics_snap WHERE snapshot_id = {sid}").collect())
    skill = sorted(tuple(str(v) for v in r.asDict().values())
                   for r in spark.sql(f"SELECT * FROM {TEST}.skill_daily_metrics_snap WHERE snapshot_id = {sid}").collect())
    cov = sorted(tuple(str(v) for v in r.asDict().values())
                 for r in spark.sql(f"SELECT * FROM {TEST}.source_coverage_snap WHERE snapshot_id = {sid}").collect())
    return {"explorer": ex, "role": role, "skill": skill, "coverage": cov,
            "pointer": _pointer(spark)}


def _seed_initial_silver(spark):
    """6 fixture postings with known classification outcomes."""
    t_a = utc(2026, 12, 21, 10, 0)
    jobs = [
        fixtures.adzuna_job(101),
        fixtures.adzuna_job(102, title="Senior Data Engineer", company="Beta Corp",
                            salary_min=60000, salary_max=90000),
        fixtures.adzuna_job(103, company="Delta Ltd", salary_min=0, salary_max=5),
        fixtures.adzuna_job(104, title="Lead Data Engineer", company="Gamma Inc",
                            salary_is_predicted="1"),
        fixtures.adzuna_job(105, title="Marketing Manager", company="Epsilon Ltd",
                            description="Grow the brand.", salary_min=40000, salary_max=60000),
        fixtures.adzuna_job(106, company="Acme Ltd", description="Python and dbt."),
    ]
    _insert_envelopes(spark, "GL-A", jobs, t_a)
    return _run_silver(spark, now=utc(2026, 12, 21, 10, 5))


# ---------------------------------------------------------------- group 1
def test_initial_publication(spark):
    _clean(spark)
    _ensure_dictionaries(spark)
    sil = _seed_initial_silver(spark)
    assert sil["new"] == 6 and sil["quarantined"] == 0, sil
    assert _cnt(spark, "job_skills") == 14, _cnt(spark, "job_skills")

    res = run_gold_publication(spark, GOLD, snapshot_id=S1,
                               now=utc(2026, 12, 21, 12, 0), run_id="gold-G1")
    assert res["status"] == "published", res
    assert all(c["passed"] for c in res["checks"].values()), res["checks"]

    # registry: exactly one row, published, with checks/row_counts recorded
    reg = _registry(spark)
    assert len(reg) == 1, reg
    assert reg[0]["snapshot_id"] == S1 and reg[0]["status"] == "published", reg
    assert reg[0]["run_id"] == "gold-G1" and reg[0]["published_at"] is not None, reg
    counts = json.loads(reg[0]["counts_json"])
    assert counts["job_explorer"] == 6 and counts["silver_postings"] == 6, counts
    checks = json.loads(reg[0]["checks_json"])
    assert all(v["passed"] for v in checks.values()), checks

    # pointer + views pinned to S1
    assert _pointer(spark) == S1
    assert _cnt(spark, "v_job_explorer") == 6
    assert _cnt(spark, "v_job_explorer", "snapshot_id != " + str(S1)) == 0

    # role daily metrics: exact rows (publication vs ingestion dates distinct:
    # posted 2026-12-20, first seen 2026-12-21 -> postings_new = 0 everywhere)
    role = _rows(spark, "role_daily_metrics_snap", f"snapshot_id = {S1}")
    assert len(role) == 4, role
    by = {(r["canonical_role"], r["seniority"]): r for r in role}
    assert (by[("data_engineer", "unknown")]["postings_observed"],
            by[("data_engineer", "unknown")]["postings_new"],
            by[("data_engineer", "unknown")]["distinct_companies"]) == (3, 0, 2), by
    assert (by[("data_engineer", "senior")]["postings_observed"],
            by[("data_engineer", "senior")]["distinct_companies"]) == (1, 1), by
    assert (by[("data_engineer", "lead")]["postings_observed"],
            by[("data_engineer", "lead")]["distinct_companies"]) == (1, 1), by
    # NOTE: 105 "Marketing Manager" classifies as seniority lead in Silver
    # (manager titles map to lead), unmatched role — verified against the
    # Silver-published explorer row before fixing this expectation.
    assert (by[("unmatched", "lead")]["postings_observed"],
            by[("unmatched", "lead")]["distinct_companies"]) == (1, 1), by
    assert all(r["metric_date"].isoformat() == "2026-12-20" for r in role), role

    # skill metrics: DE group denominator 5 (105 unmatched has no skills)
    sk = _rows(spark, "skill_daily_metrics_snap", f"snapshot_id = {S1}")
    skd = {r["skill_key"]: r for r in sk}
    assert set(skd) == {"python", "sql", "spark", "dbt"}, skd
    assert (skd["python"]["postings_with_skill"], skd["python"]["postings_in_group"],
            round(skd["python"]["demand_pct"], 6)) == (5, 5, 1.0), skd
    assert (skd["sql"]["postings_with_skill"], skd["sql"]["postings_in_group"],
            round(skd["sql"]["demand_pct"], 6)) == (4, 5, 0.8), skd
    assert (skd["spark"]["postings_with_skill"], skd["spark"]["postings_in_group"],
            round(skd["spark"]["demand_pct"], 6)) == (4, 5, 0.8), skd
    assert (skd["dbt"]["postings_with_skill"], skd["dbt"]["postings_in_group"],
            round(skd["dbt"]["demand_pct"], 6)) == (1, 5, 0.2), skd

    # source coverage: counts, salary typing, extraction coverage, freshness
    cov = _rows(spark, "source_coverage_snap", f"snapshot_id = {S1}")
    assert len(cov) == 1 and cov[0]["source"] == "adzuna" and cov[0]["country_code"] == "GB", cov
    c = cov[0]
    assert (c["postings_observed"], c["postings_new_in_snapshot"], c["distinct_companies"],
            c["postings_with_skills"], c["postings_without_skills"],
            c["postings_salary_disclosed"], c["postings_salary_predicted"],
            c["postings_salary_unknown"], c["postings_salary_excluded_from_stats"]) \
        == (6, 6, 5, 5, 1, 5, 1, 0, 1), c
    assert c["first_posted_at"] == N(utc(2026, 12, 20, 10, 0)), c
    assert c["last_ingested_at"] == N(utc(2026, 12, 21, 10, 0)), c
    assert c["last_observed_at"] == N(utc(2026, 12, 21, 10, 0)), c

    # market overview: one row, counts only, benchmarks explicitly unavailable
    mo = spark.sql(f"SELECT * FROM {TEST}.v_market_overview").collect()
    assert len(mo) == 1, mo
    m = mo[0].asDict()
    assert (m["snapshot_id"], m["postings_total"], m["distinct_companies"],
            m["postings_new"], m["unknown_work_mode_postings"], m["senior_postings"],
            m["lead_postings"], m["unknown_seniority_postings"], m["postings_with_skills"],
            m["postings_salary_disclosed"], m["postings_salary_predicted"],
            m["postings_salary_unknown"], m["postings_salary_excluded_from_stats"],
            m["skill_extraction_coverage_pct"]) \
        == (S1, 6, 5, 6, 6, 1, 2, 3, 5, 5, 1, 0, 1, 83.33), m
    assert m["salary_benchmarks_available"] is False, m
    assert "unavailable" in m["salary_benchmark_note"], m

    # no salary benchmarks from unverified GBP/annual assumptions
    assert spark.sql(f"SELECT count(*) AS n FROM {TEST}.v_salary_benchmarks").first()["n"] == 0

    # explorer filters + preserved original URLs
    assert _cnt(spark, "v_job_explorer", "array_contains(skills, 'dbt')") == 1
    assert _cnt(spark, "v_job_explorer", "company_raw = 'Acme Ltd'") == 2
    assert _cnt(spark, "v_job_explorer", "seniority = 'senior'") == 1
    url = spark.sql(f"SELECT posting_url FROM {TEST}.v_job_explorer WHERE posting_key = 'adzuna:gb:101'").first()["posting_url"]
    assert url == "https://www.adzuna.com/details/101", url
    print("GL-A OK: initial publication, metrics, unavailability semantics")


# ---------------------------------------------------------------- group 2
def test_metric_accuracy_crosscheck(spark):
    """Recompute every Gold metric from Silver with independent SQL and compare."""
    silver = spark.table(f"{TEST}.job_postings")
    skills = spark.table(f"{TEST}.job_skills")

    # role distribution
    gold_role = spark.sql(f"""
      SELECT canonical_role, seniority, sum(postings_observed) AS n
      FROM {TEST}.role_daily_metrics_snap WHERE snapshot_id = {S1}
      GROUP BY 1, 2
    """).collect()
    silver_role = silver.groupBy(
        F.coalesce(F.col("canonical_role"), F.lit("unmatched")).alias("canonical_role"),
        "seniority").count().collect()
    g = {(r["canonical_role"], r["seniority"]): r["n"] for r in gold_role}
    s = {(r["canonical_role"], r["seniority"]): r["count"] for r in silver_role}
    assert g == s, (g, s)

    # work mode distribution + distinct companies + salary typing
    m = spark.sql(f"SELECT * FROM {TEST}.v_market_overview").first().asDict()
    s_work = {r["work_mode"]: r["count"] for r in silver.groupBy("work_mode").count().collect()}
    assert m["unknown_work_mode_postings"] == s_work.get("unknown", 0), (m, s_work)
    assert m["distinct_companies"] == silver.select(F.countDistinct("company_norm")).first()[0], m
    s_sal = {r["salary_type"]: r["count"] for r in silver.groupBy("salary_type").count().collect()}
    assert (m["postings_salary_disclosed"], m["postings_salary_predicted"],
            m["postings_salary_unknown"]) == (s_sal.get("disclosed", 0),
                                                s_sal.get("predicted", 0),
                                                s_sal.get("unknown", 0)), (m, s_sal)

    # skill counts + demand percentages (distinct posting keys both sides)
    gold_sk = spark.sql(f"""
      SELECT skill_key, sum(postings_with_skill) AS with_n, first(postings_in_group) AS grp
      FROM {TEST}.skill_daily_metrics_snap WHERE snapshot_id = {S1} GROUP BY skill_key
    """).collect()
    silver_sk = {r["skill_key"]: r["n"] for r in
                 skills.groupBy("skill_key").agg(F.countDistinct("posting_key").alias("n")).collect()}
    grp_n = silver.where(F.col("canonical_role").isNotNull()).count()
    for r in gold_sk:
        assert silver_sk[r["skill_key"]] == r["with_n"], (r, silver_sk)
        assert r["grp"] == grp_n and abs(r["with_n"] / r["grp"] - r["with_n"] / grp_n) < 1e-12, r
    assert len(gold_sk) == len(silver_sk), (gold_sk, silver_sk)

    # observation counts and dq flags carried through unchanged
    ex = {r["posting_key"]: (r["observation_count"], tuple(r["dq_flags"]))
          for r in _rows(spark, "job_explorer_snap", f"snapshot_id = {S1}")}
    siv = {r["posting_key"]: (r["observation_count"], tuple(r["dq_flags"]))
          for r in _rows(spark, "job_postings")}
    assert ex == siv, (ex, siv)
    print("GL-B OK: independent Silver->Gold metric crosscheck passed")


# ---------------------------------------------------------------- group 3
def test_retry_idempotency(spark):
    before = _gold_fingerprint(spark, S1)
    reg_before = [(r["snapshot_id"], r["run_id"], r["status"]) for r in _registry(spark)]

    res = run_gold_publication(spark, GOLD, snapshot_id=S1,
                               now=utc(2026, 12, 21, 18, 0), run_id="gold-G1")
    assert res["status"] == "published", res

    after = _gold_fingerprint(spark, S1)
    assert before == after, "retry changed the Gold state"
    reg_after = [(r["snapshot_id"], r["run_id"], r["status"]) for r in _registry(spark)]
    assert reg_after == reg_before, (reg_before, reg_after)  # MERGE, no duplicate rows
    assert _cnt(spark, "snapshot_registry") == 1
    assert _cnt(spark, "job_explorer_snap") == 6  # no duplicate postings
    print("GL-C OK: retry with same snapshot_id is an exact no-op")


# ---------------------------------------------------------------- group 4
def test_new_snapshot_supersedes(spark):
    # 1) make 101 a VERIFIED salary group; make 103 verified-but-outlier
    spark.sql(f"""UPDATE {TEST}.job_postings SET salary_currency = 'USD',
      salary_period = 'annual', salary_currency_assumed = false,
      salary_period_assumed = false WHERE posting_key = 'adzuna:gb:101'""")
    spark.sql(f"""UPDATE {TEST}.job_postings SET salary_currency = 'GBP',
      salary_period = 'annual', salary_currency_assumed = false,
      salary_period_assumed = false WHERE posting_key = 'adzuna:gb:103'""")

    # 2) two new postings ingested 2026-12-22
    t_d = utc(2026, 12, 22, 9, 0)
    jobs = [fixtures.adzuna_job(201, company="Zeta Ltd", description="Python and Databricks."),
            fixtures.adzuna_job(202, company="Eta Ltd", description="Manage cloud data.")]
    _insert_envelopes(spark, "GL-D", jobs, t_d)
    sil = _run_silver(spark, now=utc(2026, 12, 22, 9, 5))
    assert sil["new"] == 2 and sil["quarantined"] == 0, sil

    res = run_gold_publication(spark, GOLD, snapshot_id=S2,
                               now=utc(2026, 12, 22, 10, 0), run_id="gold-G2")
    assert res["status"] == "published" and res["row_counts"]["silver_postings"] == 8, res
    assert all(c["passed"] for c in res["checks"].values()), res["checks"]

    # pointer moved; views serve ONLY the new snapshot; old snapshot rows retained
    assert _pointer(spark) == S2
    assert _cnt(spark, "v_job_explorer") == 8
    assert _cnt(spark, "v_job_explorer", f"snapshot_id = {S1}") == 0
    assert _cnt(spark, "job_explorer_snap", f"snapshot_id = {S1}") == 6  # retained, no deletion

    # registry: two published snapshots
    reg = _registry(spark)
    assert [(r["snapshot_id"], r["status"]) for r in reg] == [(S1, "published"), (S2, "published")], reg

    # salary benchmarks: exactly the ONE verified group (101); 103 excluded
    # (SALARY_OUTLIER); everything else excluded (unverified assumptions)
    bench = spark.sql(f"SELECT * FROM {TEST}.v_salary_benchmarks").collect()
    assert len(bench) == 1, bench
    b = bench[0].asDict()
    assert (b["country_code"], b["canonical_role"], b["salary_currency"], b["salary_period"],
            b["sample_size"], b["median_salary_min"], b["median_salary_max"],
            b["min_salary_min"], b["max_salary_max"]) \
        == ("GB", "data_engineer", "USD", "annual", 1, 50000.0, 70000.0, 50000.0, 70000.0), b

    # market overview now reports benchmarks available
    m = spark.sql(f"SELECT * FROM {TEST}.v_market_overview").first().asDict()
    assert m["salary_benchmarks_available"] is True and m["snapshot_id"] == S2, m
    assert (m["postings_total"], m["postings_new"], m["postings_with_skills"],
            m["postings_salary_excluded_from_stats"]) == (8, 2, 6, 1), m

    # source coverage: only postings first seen on the build date are new
    cov = _rows(spark, "source_coverage_snap", f"snapshot_id = {S2}")
    assert len(cov) == 1 and (cov[0]["postings_observed"], cov[0]["postings_new_in_snapshot"],
                              cov[0]["postings_with_skills"], cov[0]["postings_without_skills"],
                              cov[0]["postings_salary_disclosed"], cov[0]["postings_salary_predicted"],
                              cov[0]["postings_salary_excluded_from_stats"]) \
        == (8, 2, 6, 2, 7, 1, 1), cov

    # co-occurrence from the published snapshot
    co = spark.sql(f"SELECT * FROM {TEST}.v_skill_cooccurrence WHERE skill_a = 'python' AND skill_b = 'sql'").collect()
    assert len(co) == 1 and co[0]["postings_with_pair"] == 4, co
    print("GL-D OK: supersede, verified salary benchmarks, outlier exclusion, co-occurrence")


# ---------------------------------------------------------------- group 5
def _failing_validator(spark, target, snapshot_id):
    checks = validate_snapshot(spark, target, snapshot_id)
    checks["forced_failure"] = {"passed": False,
                                 "detail": "simulated validation failure (test GL-E)"}
    return checks


def test_failed_publication_preserves_previous(spark):
    raised = None
    try:
        run_gold_publication(spark, GOLD, snapshot_id=S3,
                             now=utc(2026, 12, 22, 11, 0), run_id="gold-G3",
                             validator=_failing_validator)
    except GoldPublicationFailed as e:
        raised = e
    assert raised is not None, "expected GoldPublicationFailed"
    assert "forced_failure" in raised.checks, raised.checks

    # registry records the failed attempt WITH its checks
    reg = _registry(spark)
    g3 = [r for r in reg if r["snapshot_id"] == S3]
    assert len(g3) == 1 and g3[0]["status"] == "failed" and g3[0]["published_at"] is None, g3
    g3_checks = json.loads(g3[0]["checks_json"])
    assert g3_checks["forced_failure"]["passed"] is False, g3_checks

    # pointer untouched; previous published snapshot keeps serving
    assert _pointer(spark) == S2
    assert _cnt(spark, "v_job_explorer") == 8
    assert _cnt(spark, "v_job_explorer", f"snapshot_id = {S3}") == 0
    # the failed build's rows exist in the snap table but are NOT served
    assert _cnt(spark, "job_explorer_snap", f"snapshot_id = {S3}") == 8
    m = spark.sql(f"SELECT snapshot_id FROM {TEST}.v_market_overview").first()["snapshot_id"]
    assert m == S2, m
    print("GL-E OK: failed publication leaves the previous snapshot serving")


# ---------------------------------------------------------------- group 6
def test_empty_silver(spark):
    # wipe Silver + Bronze (Gold stays as-is: pointer S2, snapshot rows retained)
    for t in ["bronze_adzuna_jobs", "job_postings", "job_postings_history",
              "job_skills", "quarantine_job_postings", "posting_observations"]:
        spark.sql(f"DELETE FROM {TEST}.{t}")

    res = run_gold_publication(spark, GOLD, snapshot_id=S4,
                               now=utc(2026, 12, 22, 12, 0), run_id="gold-G4")
    assert res["status"] == "failed", res
    assert res["checks"]["silver_non_empty"]["passed"] is False, res["checks"]

    # explicit failure, pointer untouched, previous snapshot still available
    assert _pointer(spark) == S2
    assert _cnt(spark, "v_job_explorer") == 8  # S2 rows still served from the snap tables
    reg = _registry(spark)
    assert [(r["snapshot_id"], r["status"]) for r in reg] == \
        [(S1, "published"), (S2, "published"), (S3, "failed"), (S4, "failed")], reg
    print("GL-F OK: empty Silver fails explicitly; previous snapshot remains available")


# ---------------------------------------------------------------- group 7
def test_schema_enforcement(spark):
    for table, expected in GOLD_COLUMNS.items():
        got = []
        for r in spark.sql(f"DESCRIBE TABLE skillsignal.gold.{table}").collect():
            if r["col_name"].startswith("#"):
                break
            got.append(r["col_name"])
        assert got == expected, (table, got)
        # test mirrors identical to production
        tgot = []
        for r in spark.sql(f"DESCRIBE TABLE {TEST}.{table if table != 'current_snapshot' else 'current_snapshot'}").collect():
            if r["col_name"].startswith("#"):
                break
            tgot.append(r["col_name"])
        assert tgot == expected, (table, tgot)
    reg_cols = [r["col_name"] for r in spark.sql(
        "DESCRIBE TABLE skillsignal.metadata.snapshot_registry").collect()
        if not r["col_name"].startswith("#")][:7]
    assert reg_cols == ["snapshot_id", "run_id", "status", "built_at", "published_at",
                        "checks", "row_counts"], reg_cols

    # production isolation: Gold empty, registry empty, Silver/Bronze untouched
    for t in ("gold.job_explorer_snap", "gold.role_daily_metrics_snap", "gold.skill_daily_metrics_snap",
              "gold.source_coverage_snap", "gold.current_snapshot", "metadata.snapshot_registry"):
        n = spark.sql(f"SELECT count(*) AS n FROM skillsignal.{t}").first()["n"]
        assert n == 0, (t, n)
    assert spark.sql("SELECT count(*) AS n FROM skillsignal.silver.job_postings").first()["n"] == 50
    assert spark.sql("SELECT count(*) AS n FROM skillsignal.silver.job_skills").first()["n"] == 45
    assert spark.sql("SELECT count(*) AS n FROM skillsignal.bronze.adzuna_jobs").first()["n"] == 50
    print("GL-G OK: schemas enforced; production untouched")


# ---------------------------------------------------------------- runner
GROUPS = [
    ("initial_publication", test_initial_publication),
    ("metric_accuracy_crosscheck", test_metric_accuracy_crosscheck),
    ("retry_idempotency", test_retry_idempotency),
    ("new_snapshot_supersedes", test_new_snapshot_supersedes),
    ("failed_publication_preserves_previous", test_failed_publication_preserves_previous),
    ("empty_silver", test_empty_silver),
    ("schema_enforcement", test_schema_enforcement),
]


def run_all(spark):
    tz = spark.conf.get("spark.sql.session.timeZone")
    assert tz in ("UTC", "Etc/UTC"), f"unexpected session timezone {tz}"
    # production isolation precondition
    for t in ("gold.job_explorer_snap", "gold.current_snapshot", "metadata.snapshot_registry"):
        n = spark.sql(f"SELECT count(*) AS n FROM skillsignal.{t}").first()["n"]
        assert n == 0, f"production {t} not empty before tests: {n}"

    results = {}
    for name, fn in GROUPS:
        try:
            fn(spark)
            results[name] = "PASSED"
        except Exception:
            traceback.print_exc()
            results[name] = "FAILED"
    print("\n=== Gold publication test suite ===")
    for name, _ in GROUPS:
        print(f"  {name}: {results[name]}")
    ok = all(v == "PASSED" for v in results.values())
    print(f"RESULT: {'ALL PASSED' if ok else 'FAILURES PRESENT'}")
    return ok
