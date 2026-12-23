"""Isolated tests for Bronze -> Silver processing (Phase 6).

Runs entirely against the skillsignal.test schema with synthetic fixture
payloads only: no external requests, no credentials, no production tables
touched. Production Silver tables must stay empty while these run (asserted
in test_schema_enforcement).

Scenarios covered:
  1. initial load + full classification            (test_initial_load, SL-A)
  2. changed payload -> SCD2 version + history     (test_scd2_change, SL-B)
  3. unchanged run -> observation integration      (test_observations, SL-C)
  4. retry idempotency (same inputs re-run)       (test_retry_idempotency)
  5. quarantine rules + idempotent quarantine      (test_quarantine, SL-D)
  6. keep-flags on kept records                    (test_dq_flags, SL-E)
  7. classification specifics                      (test_classification, SL-F)
  8. schema enforcement vs the approved contract  (test_schema_enforcement)
"""
import json
import traceback
from datetime import datetime, timezone

from pyspark.sql import functions as F

from ingestion.config import silver_target_for
from ingestion.hashing import payload_hash
from tests import fixtures
from transformations.silver_loader import run_silver_load
from transformations.silver_transform import SILVER_COLUMNS, SKILLS_COLUMNS

TEST = "skillsignal.test"
TARGET = silver_target_for("test")

QUARANTINE_COLUMNS = ["posting_key", "source", "reason_code", "details",
                      "payload", "payload_hash", "bronze_run_id",
                      "quarantined_at", "review_status"]


def utc(y, mo, d, h=0, mi=0):
    return datetime(y, mo, d, h, mi, tzinfo=timezone.utc)


def N(dt):
    """Aware -> naive for comparison with Spark-collected timestamps (UTC session)."""
    return dt.replace(tzinfo=None)


def _clean(spark):
    for t in ["bronze_adzuna_jobs", "job_postings", "job_postings_history",
              "job_skills", "quarantine_job_postings", "posting_observations"]:
        spark.sql(f"DELETE FROM {TEST}.{t}")


def _ensure_dictionaries(spark):
    """Config seeds only (dictionary/alias rows, never job records)."""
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


def _insert_observations(spark, run_id, posting_keys, observed_at):
    rows = [(run_id, "adzuna", k, observed_at) for k in posting_keys]
    spark.createDataFrame(
        rows, "run_id STRING, source STRING, posting_key STRING, observed_at TIMESTAMP") \
        .write.mode("append").saveAsTable(f"{TEST}.posting_observations")


def _run(spark, now, run_id=None):
    return run_silver_load(spark, TARGET, run_id=run_id, now=now)


def _rows(spark, table, where="1=1", order=None):
    q = f"SELECT * FROM {TEST}.{table} WHERE {where}"
    if order:
        q += f" ORDER BY {order}"
    return [r.asDict() for r in spark.sql(q).collect()]


def _one(spark, table, where):
    rs = _rows(spark, table, where)
    assert len(rs) == 1, f"expected 1 row in {table} where [{where}], got {len(rs)}"
    return rs[0]


def _cnt(spark, table, where="1=1"):
    return spark.table(f"{TEST}.{table}").where(where).count()


def _snapshot(spark):
    """Full Silver-state fingerprint for retry idempotency checks."""
    postings = sorted((r["posting_key"], r["payload_hash"], r["observation_count"],
                       str(r["valid_from"]), str(r["last_seen_at"]))
                      for r in _rows(spark, "job_postings"))
    history = sorted((r["posting_key"], r["payload_hash"], str(r["valid_from"]),
                      str(r["valid_to"]), r["closed_reason"])
                     for r in _rows(spark, "job_postings_history"))
    skills = sorted((r["posting_key"], r["skill_key"], r["payload_hash"])
                    for r in _rows(spark, "job_skills"))
    quarantine = sorted((r["posting_key"], r["reason_code"])
                        for r in _rows(spark, "quarantine_job_postings"))
    return {"postings": postings, "history": history, "skills": skills,
            "quarantine": quarantine}


# ---------------------------------------------------------------- group 1
def test_initial_load(spark):
    t_a = utc(2026, 12, 21, 10, 0)
    jobs = [fixtures.adzuna_job(i) for i in (1, 2, 3, 4)]
    jobs.append(fixtures.adzuna_job(5, contract_time="full_time",
                                    contract_type="permanent"))
    _insert_envelopes(spark, "SL-A", jobs, t_a)
    res = _run(spark, now=utc(2026, 12, 21, 10, 5))
    assert res["new"] == 5 and res["changed"] == 0 and res["observation_updates"] == 0, res
    assert res["valid"] == 5 and res["quarantined"] == 0
    assert res["silver_rows"] == 5 and res["history_rows"] == 0
    assert res["quarantine_rows_total"] == 0
    p1 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:1'")
    assert p1["title_norm"] == "data engineer" and p1["company_norm"] == "acme ltd"
    assert p1["canonical_role"] == "data_engineer" and p1["role_match_method"] == "alias_in_title"
    assert abs(p1["role_confidence"] - 0.9) < 1e-9
    assert p1["seniority"] == "unknown" and p1["seniority_confidence"] == 0.0
    assert p1["work_mode"] == "unknown" and p1["work_mode_confidence"] == 0.0
    assert p1["employment_type"] == "unknown" and p1["contract_nature"] == "unknown"
    assert p1["city"] == "London" and p1["country_code"] == "GB"
    assert p1["salary_type"] == "disclosed"
    assert p1["salary_currency"] == "GBP" and p1["salary_currency_assumed"] is True
    assert p1["salary_period"] == "annual" and p1["salary_period_assumed"] is True
    assert p1["salary_min_raw"] == 50000.0 and p1["salary_max_raw"] == 70000.0
    assert p1["source_status"] == "observed"
    assert p1["first_seen_at"] == N(t_a) and p1["valid_from"] == N(t_a) and p1["last_seen_at"] == N(t_a)
    assert p1["observation_count"] == 1 and p1["bronze_run_id"] == "SL-A"
    assert p1["updated_at"] == N(utc(2026, 12, 21, 10, 5))
    assert sorted(p1["skills"]) == ["python", "spark", "sql"]
    assert p1["dq_flags"] == []
    p5 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:5'")
    assert p5["employment_type"] == "full_time" and p5["contract_nature"] == "permanent"
    sk1 = _rows(spark, "job_skills", "posting_key = 'adzuna:gb:1'")
    assert sorted(r["skill_key"] for r in sk1) == ["python", "spark", "sql"]
    for r in sk1:
        assert r["matched_in"] == "description"  # fixture skills live in the description
        assert r["payload_hash"] == p1["payload_hash"]
        assert r["extracted_at"] == N(utc(2026, 12, 21, 10, 5))
    assert res["skills_rows_total"] == 15  # 5 postings x 3 skills


# ---------------------------------------------------------------- group 2
def test_scd2_change(spark):
    t_a = utc(2026, 12, 21, 10, 0)
    t_b = utc(2026, 12, 21, 11, 0)
    now_b = utc(2026, 12, 21, 11, 5)
    changed = fixtures.adzuna_job(1, salary_max=90000,
                                  description="Build pipelines with Python, SQL, Spark and Databricks.")
    _insert_envelopes(spark, "SL-B", [changed], t_b)
    res = _run(spark, now=now_b)
    assert res["new"] == 0 and res["changed"] == 1 and res["observation_updates"] == 0, res
    assert res["silver_rows"] == 5 and res["history_rows"] == 1
    p1 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:1'")
    assert p1["salary_max_raw"] == 90000.0
    assert p1["valid_from"] == N(t_b) and p1["first_seen_at"] == N(t_a)  # first_seen preserved
    assert p1["observation_count"] == 1 and p1["bronze_run_id"] == "SL-B"
    assert p1["updated_at"] == N(now_b)
    assert sorted(p1["skills"]) == ["databricks", "python", "spark", "sql"]
    h = _one(spark, "job_postings_history", "posting_key = 'adzuna:gb:1'")
    assert h["salary_max_raw"] == 70000.0
    assert h["valid_from"] == N(t_a) and h["valid_to"] == N(now_b)
    assert h["closed_reason"] == "payload_changed"
    assert h["observation_count"] == 1 and h["bronze_run_id"] == "SL-A"
    # unchanged siblings are no-ops
    p2 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:2'")
    assert p2["bronze_run_id"] == "SL-A" and p2["observation_count"] == 1
    # skills replaced for the changed posting only, pinned to the new hash
    sk1 = _rows(spark, "job_skills", "posting_key = 'adzuna:gb:1'")
    assert len(sk1) == 4 and all(r["payload_hash"] == p1["payload_hash"] for r in sk1)
    assert _cnt(spark, "job_skills", "posting_key = 'adzuna:gb:2'") == 3  # untouched


# ---------------------------------------------------------------- group 3
def test_observations(spark):
    t_c = utc(2026, 12, 21, 12, 0)
    # SL-C0 observed posting 3 BEFORE its version landed -> must NOT count
    _insert_observations(spark, "SL-C0", ["adzuna:gb:3"], utc(2026, 12, 21, 9, 0))
    _insert_observations(spark, "SL-C", ["adzuna:gb:1", "adzuna:gb:2"], t_c)
    res = _run(spark, now=utc(2026, 12, 21, 12, 5))
    assert res["observation_updates"] == 2 and res["changed"] == 0 and res["new"] == 0, res
    assert res["history_rows"] == 1  # no new versions
    p1 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:1'")
    assert p1["observation_count"] == 2 and p1["last_observed_run_id"] == "SL-C"
    assert p1["last_seen_at"] == N(t_c)
    assert p1["valid_from"] == N(utc(2026, 12, 21, 11, 0))  # version unchanged
    assert p1["bronze_run_id"] == "SL-B"
    p2 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:2'")
    assert p2["observation_count"] == 2 and p2["last_observed_run_id"] == "SL-C"
    p3 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:3'")
    assert p3["observation_count"] == 1 and p3["last_observed_run_id"] == "SL-A", \
        "pre-version observation must not count for the current version"


# ---------------------------------------------------------------- group 4
def test_retry_idempotency(spark):
    before = _snapshot(spark)
    res = _run(spark, now=utc(2026, 12, 21, 12, 30))  # same inputs, different clock
    after = _snapshot(spark)
    assert before == after, "retry changed Silver state"
    assert res["new"] == 0 and res["changed"] == 0 and res["observation_updates"] == 0, res
    # a second consecutive retry changes nothing either
    res2 = _run(spark, now=utc(2026, 12, 21, 12, 45))
    assert _snapshot(spark) == before, "second retry changed Silver state"
    assert res2["observation_updates"] == 0


# ---------------------------------------------------------------- group 5
def test_quarantine(spark):
    t_d = utc(2026, 12, 21, 13, 0)
    bad_jobs = [
        fixtures.adzuna_job(10, title=""),                # INVALID_TITLE
        fixtures.adzuna_job(11, created="not-a-date"),    # BAD_TIMESTAMP
        fixtures.adzuna_job(12, redirect_url=None),        # MISSING_URL
        fixtures.adzuna_job(13, salary_min=-5),            # SALARY_ABSURD
    ]
    _insert_envelopes(spark, "SL-D", bad_jobs, t_d)
    res = _run(spark, now=utc(2026, 12, 21, 13, 5))
    assert res["quarantined"] == 4, res
    assert res["quarantine_by_reason"] == {"INVALID_TITLE": 1, "BAD_TIMESTAMP": 1,
                                            "MISSING_URL": 1, "SALARY_ABSURD": 1}
    assert _cnt(spark, "job_postings") == 5  # quarantined records never enter Silver
    assert _cnt(spark, "job_skills", "posting_key LIKE 'adzuna:gb:1%' AND posting_key IN ('adzuna:gb:10','adzuna:gb:11','adzuna:gb:12','adzuna:gb:13')") == 0
    for key, reason in [("adzuna:gb:10", "INVALID_TITLE"), ("adzuna:gb:11", "BAD_TIMESTAMP"),
                        ("adzuna:gb:12", "MISSING_URL"), ("adzuna:gb:13", "SALARY_ABSURD")]:
        row = _one(spark, "quarantine_job_postings", f"posting_key = '{key}'")
        assert row["reason_code"] == reason and row["review_status"] == "pending"
        assert row["details"] == reason
        assert row["payload"] is not None and row["bronze_run_id"] == "SL-D"
    # retry: quarantine MERGE must not duplicate
    _run(spark, now=utc(2026, 12, 21, 13, 10))
    assert _cnt(spark, "quarantine_job_postings") == 4


# ---------------------------------------------------------------- group 6
def test_dq_flags(spark):
    t_e = utc(2026, 12, 21, 14, 0)
    jobs = [
        fixtures.adzuna_job(14, company=None),   # MISSING_COMPANY (kept)
        fixtures.adzuna_job(15, salary_min=0),   # SALARY_OUTLIER (kept)
        fixtures.adzuna_job(16, location={"display_name": "UK", "area": ["UK"]}),  # LOCATION_VAGUE (kept)
        fixtures.adzuna_job(17, title="Chief Potato Peeler"),  # ROLE_UNMATCHED (kept)
    ]
    _insert_envelopes(spark, "SL-E", jobs, t_e)
    res = _run(spark, now=utc(2026, 12, 21, 14, 5))
    # The loader processes ALL latest bronze versions each run: 9 valid
    # (SL-A/SL-B keys + the 4 new SL-E records) and SL-D's 4 bad ones
    # re-quarantined idempotently (no NEW quarantine rows).
    assert res["valid"] == 9 and res["quarantined"] == 4, res
    assert _cnt(spark, "quarantine_job_postings") == 4
    assert _cnt(spark, "job_postings") == 9  # all four kept
    p14 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:14'")
    assert "MISSING_COMPANY" in p14["dq_flags"]
    assert p14["company_raw"] is None and p14["company_norm"] is None
    p15 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:15'")
    assert "SALARY_OUTLIER" in p15["dq_flags"]
    assert p15["salary_type"] == "disclosed" and p15["salary_min_raw"] == 0.0
    p16 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:16'")
    assert "LOCATION_VAGUE" in p16["dq_flags"]
    assert p16["city"] is None and p16["country_code"] == "GB"
    p17 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:17'")
    assert "ROLE_UNMATCHED" in p17["dq_flags"]
    assert p17["canonical_role"] is None and p17["role_match_method"] is None
    assert abs(p17["role_confidence"] - 0.1) < 1e-9


# ---------------------------------------------------------------- group 7
def test_classification(spark):
    t_f = utc(2026, 12, 21, 15, 0)
    jobs = [
        fixtures.adzuna_job(18, title="Senior Data Engineer"),
        fixtures.adzuna_job(19, title="Machine Learning Engineer"),
        fixtures.adzuna_job(20, title="Data Engineer (Remote)"),
        fixtures.adzuna_job(21, title="Lead Data Engineer",
                            description="Hybrid working in our London office. Azure and Databricks stack."),
    ]
    _insert_envelopes(spark, "SL-F", jobs, t_f)
    res = _run(spark, now=utc(2026, 12, 21, 15, 5))
    # Full latest-version scope: 13 valid now, 4 re-quarantined (SL-D, idempotent)
    assert res["valid"] == 13 and res["quarantined"] == 4, res
    assert _cnt(spark, "quarantine_job_postings") == 4
    p18 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:18'")
    assert p18["seniority"] == "senior" and p18["seniority_confidence"] == 0.8
    p19 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:19'")
    assert p19["canonical_role"] == "ml_engineer"
    p20 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:20'")
    assert p20["work_mode"] == "remote" and p20["work_mode_confidence"] == 0.8
    p21 = _one(spark, "job_postings", "posting_key = 'adzuna:gb:21'")
    assert p21["seniority"] == "lead"
    assert p21["work_mode"] == "hybrid"  # hybrid wins over remote when both appear
    assert "azure" in p21["skills"] and "databricks" in p21["skills"]
    az = _one(spark, "job_skills", "posting_key = 'adzuna:gb:21' AND skill_key = 'azure'")
    assert az["matched_in"] == "description"


# ---------------------------------------------------------------- group 8
def test_schema_enforcement(spark):
    def cols(tbl):
        out = []
        for r in spark.sql(f"DESCRIBE TABLE {TEST}.{tbl}").collect():
            if r["col_name"].startswith("#"):
                break
            out.append(r["col_name"])
        return out
    assert cols("job_postings") == SILVER_COLUMNS
    assert cols("job_postings_history") == SILVER_COLUMNS + ["valid_to", "closed_reason", "closed_at"]
    assert cols("job_skills") == SKILLS_COLUMNS
    assert cols("quarantine_job_postings") == QUARANTINE_COLUMNS
    # production isolation: prod Silver must still be untouched by tests
    for t in ["skillsignal.silver.job_postings", "skillsignal.silver.job_postings_history",
              "skillsignal.silver.job_skills", "skillsignal.quarantine.job_postings"]:
        assert spark.table(t).count() == 0, f"{t} must be empty during test runs"


GROUPS = [
    ("test_initial_load", test_initial_load),
    ("test_scd2_change", test_scd2_change),
    ("test_observations", test_observations),
    ("test_retry_idempotency", test_retry_idempotency),
    ("test_quarantine", test_quarantine),
    ("test_dq_flags", test_dq_flags),
    ("test_classification", test_classification),
    ("test_schema_enforcement", test_schema_enforcement),
]


def run_all(spark):
    """Canonical order; prints per-group PASS/FAIL and a summary."""
    tz = spark.sql("SELECT current_timezone()").first()[0]
    assert tz in ("UTC", "Etc/UTC"), f"tests assume a UTC session timezone, got {tz}"
    _clean(spark)
    _ensure_dictionaries(spark)
    print(f"dictionaries ready; timezone={tz}")
    results = []
    for name, fn in GROUPS:
        try:
            fn(spark)
            results.append((name, True, ""))
            print(f"PASS {name}")
        except AssertionError as e:
            traceback.print_exc()
            results.append((name, False, str(e)[:300]))
            print(f"FAIL {name}: {e}")
        except Exception as e:  # a crash in one group must not kill the suite
            results.append((name, False, f"{type(e).__name__}: {str(e)[:300]}"))
            print(f"FAIL {name}: {type(e).__name__}: {str(e)[:300]}")
    ok = all(r[1] for r in results)
    print("\nFinal Silver test state:")
    for t in ["bronze_adzuna_jobs", "job_postings", "job_postings_history",
              "job_skills", "quarantine_job_postings", "posting_observations"]:
        print(f"  {TEST}.{t}: {_cnt(spark, t)} rows")
    print(f"\nSILVER SUITE: {'ALL PASSED' if ok else 'FAILURES PRESENT'} ({sum(r[1] for r in results)}/{len(results)})")
    return ok