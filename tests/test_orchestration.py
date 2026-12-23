"""Isolated orchestration tests (Phase 8): task wrappers + finalization.

Runs entirely against the skillsignal.test schema with MockAdapter fixtures
only: zero external requests, zero credentials, zero production writes.
Every production table — including the new pipeline_runs /
pipeline_task_runs — must stay untouched (asserted in
test_production_isolation, together with unchanged production
Bronze/Silver/Gold/registry/manifest counts).

Scenarios covered (Phase 8 requirement 9):
  1. end-to-end dry_run success                     (test_e2e_dry_run)
  2. disabled-source / blocked-budget handling      (test_disabled_sources)
  3. partial ingestion -> pipeline partial           (test_partial_ingestion)
  4. upstream failure -> chain skipped + finalization still closes
                                                    (test_upstream_failure)
  5. Gold publication failure -> previous snapshot keeps serving
                                                    (test_gold_failure_preserves_previous)
  6. retry idempotency (no new history rows, no unnecessary snapshots)
                                                    (test_retry_idempotency)
  7. overlapping-run prevention + stale->interrupted
                                                    (test_overlapping_run_prevention)
  8. production isolation                           (test_production_isolation)
"""
import traceback

from pyspark.sql import functions as F

from orchestration.common import (parse_params, get_dbutils, pipeline_run_row,
                                  task_run_rows, api_calls_for_pipeline)
from orchestration.preflight import run_preflight
from orchestration.tasks import (run_preflight_task, run_bronze_task,
                                 run_silver_task, run_gold_task,
                                 run_finalization_task,
                                 PreflightTaskError, GoldTaskError)
from tests import fixtures

TEST = "skillsignal.test"
SCOPE_KEY = "gb|data engineer"
DE_KEY = "de|data engineer"

# deterministic snapshot ids (distinct from every earlier suite constant)
S_ORA = 1798110000
S_ORC = 1798110100


def _clean(spark):
    """Full test-env reset: Bronze, Silver, metadata mirrors, Gold mirrors,
    and the pipeline observability tables."""
    for t in ["bronze_adzuna_jobs", "bronze_remotive_jobs", "job_postings",
              "job_postings_history", "job_skills", "quarantine_job_postings",
              "posting_observations", "ingestion_runs", "query_manifests",
              "checkpoints", "job_explorer_snap", "role_daily_metrics_snap",
              "skill_daily_metrics_snap", "source_coverage_snap",
              "current_snapshot", "snapshot_registry",
              "pipeline_runs", "pipeline_task_runs"]:
        spark.sql(f"DELETE FROM {TEST}.{t}")


def _prow(spark, prid):
    return pipeline_run_row(spark, "test", prid)


def _trows(spark, prid):
    return {r["task_key"]: r for r in task_run_rows(spark, "test", prid)}


def _cnt(spark, table, where="1=1"):
    return spark.table(f"{TEST}.{table}").where(where).count()


def _manifests(spark, prid):
    return api_calls_for_pipeline(spark, "test", prid)


def _pointer(spark):
    rows = spark.sql(f"SELECT snapshot_id FROM {TEST}.current_snapshot").collect()
    return rows[0]["snapshot_id"] if rows else None


def _registry(spark):
    return [(r["snapshot_id"], r["status"]) for r in
            spark.table(f"{TEST}.snapshot_registry").collect()]


# ------------------------------------------------------------- group 1
def test_e2e_dry_run(spark):
    _clean(spark)
    raw = {"pipeline_run_id": "OR-A", "environment": "test",
           "execution_mode": "dry_run", "sources": "adzuna",
           "allow_external_calls": "false", "snapshot_id": str(S_ORA)}
    params = parse_params(raw, strict=True)
    assert params.environment == "test" and params.execution_mode == "dry_run"
    assert params.sources == ("adzuna",) and params.allow_external_calls is False

    m_pre = run_preflight_task(spark, params, dbutils=get_dbutils())
    failed_checks = [n for n, c in m_pre["checks"].items() if not c["passed"]]
    assert not failed_checks, m_pre["checks"]

    pages = {SCOPE_KEY: [fixtures.adzuna_page(
        [fixtures.adzuna_job(i) for i in range(1, 6)])]}
    m_bro = run_bronze_task(spark, params, mock_pages={"adzuna": pages})
    assert m_bro["action"] == "ingest" and m_bro["mode"] == "dry_run"
    assert m_bro["sources"]["adzuna"]["status"] == "succeeded"
    assert m_bro["sources"]["adzuna"]["counters"]["new"] == 5
    assert m_bro["partial"] is False
    assert m_bro["api_calls_used"] == 1

    # every manifest row of this run is a MOCK call (mock=true in request_params)
    mocks = (spark.table(f"{TEST}.query_manifests")
             .where(F.col("run_id") == "OR-A-bronze-adzuna")
             .select(F.expr("variant_get(request_params, '$.mock', 'boolean')")
                     .alias("mock")).collect())
    assert len(mocks) == 1 and mocks[0]["mock"] is True, mocks

    m_sil = run_silver_task(spark, params)
    assert _cnt(spark, "job_postings") == 5

    m_gold = run_gold_task(spark, params)
    assert m_gold["action"] == "published" and m_gold["snapshot_id"] == S_ORA

    m_fin = run_finalization_task(spark, raw)
    assert m_fin["status"] == "succeeded", m_fin

    row = _prow(spark, "OR-A")
    assert row["status"] == "succeeded" and row["execution_mode"] == "dry_run"
    assert row["environment"] == "test" and row["allow_external_calls"] is False
    assert row["sources"] == "adzuna" and row["ended_at"] is not None

    t = _trows(spark, "OR-A")
    assert set(t) == {"preflight_validation", "bronze_ingestion",
                      "silver_processing", "gold_publication", "run_finalization"}
    assert all(r["status"] == "succeeded" for r in t.values()), t

    assert _registry(spark) == [(S_ORA, "published")]
    assert _pointer(spark) == S_ORA
    print("OR-A OK: end-to-end dry_run pipeline succeeded with full evidence")


# ------------------------------------------------------------- group 2
def test_disabled_sources(spark):
    # daily_ingestion with the master gate closed: recorded skips, zero calls
    raw = {"pipeline_run_id": "OR-B", "environment": "test",
           "execution_mode": "daily_ingestion", "sources": "adzuna,remotive",
           "allow_external_calls": "false"}
    params = parse_params(raw, strict=True)
    m = run_bronze_task(spark, params, dbutils=get_dbutils())
    assert m["action"] == "ingest" and m["mode"] == "daily_ingestion"
    for s in ("adzuna", "remotive"):
        assert m["sources"][s]["status"] == "skipped", m
        assert "allow_external_calls=false" in m["sources"][s]["reason"], m
    assert m["api_calls_used"] == 0 and _manifests(spark, "OR-B") == 0
    assert _trows(spark, "OR-B")["bronze_ingestion"]["status"] == "succeeded"

    # gate open BUT budget inactive: a blocked state is a recorded skip,
    # never authorization (adzuna only — remotive's test budget is active)
    spark.sql(f"UPDATE {TEST}.api_request_budget SET active=false "
              "WHERE source='adzuna'")
    try:
        raw2 = {"pipeline_run_id": "OR-B2", "environment": "test",
                "execution_mode": "daily_ingestion", "sources": "adzuna",
                "allow_external_calls": "true"}
        params2 = parse_params(raw2, strict=True)
        assert params2.allow_external_calls is True
        m2 = run_bronze_task(spark, params2, dbutils=get_dbutils())
        assert m2["sources"]["adzuna"]["status"] == "skipped"
        assert m2["sources"]["adzuna"]["reason"].startswith("budget:"), m2
        assert m2["api_calls_used"] == 0 and _manifests(spark, "OR-B2") == 0
    finally:
        spark.sql(f"UPDATE {TEST}.api_request_budget SET active=true "
                  "WHERE source='adzuna'")
    print("OR-B OK: disabled sources and blocked budgets are recorded skips, "
          "never authorization")


# ------------------------------------------------------------- group 3
def test_partial_ingestion(spark):
    _clean(spark)
    raw = {"pipeline_run_id": "OR-C", "environment": "test",
           "execution_mode": "dry_run", "sources": "adzuna",
           "allow_external_calls": "false", "snapshot_id": str(S_ORC)}
    params = parse_params(raw, strict=True)
    run_preflight_task(spark, params, dbutils=get_dbutils())

    # gb scope succeeds (1 new posting); de scope exhausts retries -> scope error
    pages = {SCOPE_KEY: [fixtures.adzuna_page([fixtures.adzuna_job(201)])],
             DE_KEY: [{"status": 500}] * 4}
    m_bro = run_bronze_task(spark, params, mock_pages={"adzuna": pages})
    assert m_bro["partial"] is True, m_bro
    assert m_bro["sources"]["adzuna"]["status"] == "partial"
    assert m_bro["sources"]["adzuna"]["counters"]["new"] == 1
    assert m_bro["api_calls_used"] == 5  # 1 gb success + 4 de attempts
    # the failed scope left no checkpoint; the succeeded scope advanced
    assert _cnt(spark, "checkpoints", f"scope='{SCOPE_KEY}'") == 1
    assert _cnt(spark, "checkpoints", f"scope='{DE_KEY}'") == 0

    run_silver_task(spark, params)
    assert _cnt(spark, "job_postings") == 1

    m_gold = run_gold_task(spark, params)
    assert m_gold["action"] == "published" and m_gold["snapshot_id"] == S_ORC

    m_fin = run_finalization_task(spark, raw)
    assert m_fin["status"] == "partial", m_fin
    row = _prow(spark, "OR-C")
    assert row["status"] == "partial" and row["error"] is None
    t = _trows(spark, "OR-C")
    assert all(t[k]["status"] == "succeeded" for k in
               ("preflight_validation", "bronze_ingestion", "silver_processing",
                "gold_publication", "run_finalization"))
    print("OR-C OK: partial ingestion continues the pipeline and closes it "
          "as partial")


# ------------------------------------------------------------- group 4
def test_upstream_failure(spark):
    _clean(spark)
    # simulate an active overlapping run -> preflight fails closed
    spark.sql(f"""
        INSERT INTO {TEST}.pipeline_runs
        (pipeline_run_id, job_run_id, environment, execution_mode, sources,
         processing_date, allow_external_calls, status, started_at)
        VALUES ('OR-OTHER', NULL, 'test', 'dry_run', 'adzuna', NULL, false,
                'running', current_timestamp())
    """)
    try:
        raw = {"pipeline_run_id": "OR-D", "environment": "test",
               "execution_mode": "dry_run", "sources": "adzuna",
               "allow_external_calls": "false"}
        params = parse_params(raw, strict=True)
        raised = None
        try:
            run_preflight_task(spark, params, dbutils=get_dbutils())
        except PreflightTaskError as e:
            raised = e
        assert raised is not None and "no_overlapping_run" in str(raised), raised

        # upstream failed: silver/gold never run (job graph skip) — but
        # finalization still executes and closes the run with evidence
        m_fin = run_finalization_task(spark, raw)
        assert m_fin["status"] == "failed", m_fin
        assert m_fin["task_summary"]["preflight_validation"] == "failed"
        for key in ("bronze_ingestion", "silver_processing", "gold_publication"):
            assert m_fin["task_summary"][key] == "skipped", m_fin

        row = _prow(spark, "OR-D")
        assert row["status"] == "failed" and row["ended_at"] is not None
        assert row["error"] and "overlapping" in row["error"], row["error"]
        t = _trows(spark, "OR-D")
        assert t["run_finalization"]["status"] == "succeeded"
        # nothing was processed at all
        assert _cnt(spark, "bronze_adzuna_jobs") == 0
        assert _cnt(spark, "job_postings") == 0
        assert _cnt(spark, "job_explorer_snap") == 0 and _pointer(spark) is None
        print("OR-D OK: upstream failure skips the chain; finalization still "
              "records everything")
    finally:
        spark.sql(f"DELETE FROM {TEST}.pipeline_runs "
                  "WHERE pipeline_run_id = 'OR-OTHER'")


# ------------------------------------------------------------- group 5
def test_gold_failure_preserves_previous(spark):
    _clean(spark)
    raw = {"pipeline_run_id": "OR-E", "environment": "test",
           "execution_mode": "dry_run", "sources": "adzuna",
           "allow_external_calls": "false"}
    params = parse_params(raw, strict=True)
    run_preflight_task(spark, params, dbutils=get_dbutils())

    # publish a first snapshot (posting 201) so a previous state exists
    run_bronze_task(spark, params, mock_pages={
        "adzuna": {SCOPE_KEY: [fixtures.adzuna_page([fixtures.adzuna_job(201)])]}})
    run_silver_task(spark, params)
    m_gold = run_gold_task(spark, params)
    assert m_gold["action"] == "published"
    prev_sid = m_gold["snapshot_id"]
    prev_rows = _cnt(spark, "job_explorer_snap", f"snapshot_id = {prev_sid}")
    assert prev_rows == 1

    # Silver now changes (posting 202) but Gold publication FAILS
    run_bronze_task(spark, params, mock_pages={
        "adzuna": {SCOPE_KEY: [fixtures.adzuna_page([fixtures.adzuna_job(202)])]}})
    run_silver_task(spark, params)
    assert _cnt(spark, "job_postings") == 2

    import orchestration.tasks as tasks_mod
    orig = tasks_mod.run_gold_publication

    def _fail_pub(spark_, target, snapshot_id=None, run_id=None, validator=None):
        return {"status": "failed"}

    tasks_mod.run_gold_publication = _fail_pub
    raised = None
    try:
        try:
            tasks_mod.run_gold_task(spark, params)
        except GoldTaskError as e:
            raised = e
    finally:
        tasks_mod.run_gold_publication = orig
    assert raised is not None, "expected GoldTaskError"

    # previous published snapshot keeps serving; pointer untouched
    assert _pointer(spark) == prev_sid
    assert _cnt(spark, "v_job_explorer") == prev_rows

    m_fin = run_finalization_task(spark, raw)
    assert m_fin["status"] == "failed"
    assert m_fin["task_summary"]["gold_publication"] == "failed"
    row = _prow(spark, "OR-E")
    assert row["status"] == "failed" and "GoldTaskError" in row["error"]
    print("OR-E OK: Gold failure preserves the previous published snapshot "
          "and closes the run as failed")


# ------------------------------------------------------------- group 6
def test_retry_idempotency(spark):
    # continues from group 5 state: pointer=prev_sid, Silver=2 postings (201,202)
    raw = {"pipeline_run_id": "OR-F", "environment": "test",
           "execution_mode": "dry_run", "sources": "adzuna",
           "allow_external_calls": "false"}
    params = parse_params(raw, strict=True)
    run_preflight_task(spark, params, dbutils=get_dbutils())

    # same fixtures again: nothing new in Bronze, exact no-op in Silver
    m_bro = run_bronze_task(spark, params, mock_pages={
        "adzuna": {SCOPE_KEY: [fixtures.adzuna_page(
            [fixtures.adzuna_job(201), fixtures.adzuna_job(202)])]}})
    c = m_bro["sources"]["adzuna"]["counters"]
    assert (c["new"], c["changed"]) == (0, 0), c

    run_silver_task(spark, params)
    assert _cnt(spark, "job_postings") == 2
    assert _cnt(spark, "job_postings_history") == 0
    reg_before = set(_registry(spark))

    # Silver still differs from the published pointer -> publishes once;
    # a second identical attempt is skipped (no unnecessary snapshot)
    m_gold1 = run_gold_task(spark, params)
    assert m_gold1["action"] == "published"
    new_sid = m_gold1["snapshot_id"]
    assert _pointer(spark) == new_sid
    m_gold2 = run_gold_task(spark, params)
    assert m_gold2["action"] == "skipped_unchanged", m_gold2
    assert m_gold2["published_snapshot_id"] == new_sid
    assert set(_registry(spark)) == reg_before | {(new_sid, "published")}
    assert _cnt(spark, "job_postings_history") == 0

    m_fin = run_finalization_task(spark, raw)
    assert m_fin["status"] == "succeeded", m_fin
    print("OR-F OK: retry is idempotent — no new history rows, no "
          "unnecessary snapshots")


# ------------------------------------------------------------- group 7
def test_overlapping_run_prevention(spark):
    _clean(spark)
    params = parse_params({"pipeline_run_id": "OR-G", "environment": "test",
                           "execution_mode": "dry_run", "sources": "adzuna"},
                          strict=True)

    # an active run in the same environment -> preflight fails closed
    spark.sql(f"""
        INSERT INTO {TEST}.pipeline_runs
        (pipeline_run_id, job_run_id, environment, execution_mode, sources,
         processing_date, allow_external_calls, status, started_at)
        VALUES ('OR-G-OTHER', NULL, 'test', 'dry_run', 'adzuna', NULL, false,
                'running', current_timestamp())
    """)
    try:
        res = run_preflight(spark, params, dbutils=get_dbutils())
        assert res["passed"] is False
        ov = res["checks"]["no_overlapping_run"]
        assert ov["passed"] is False and "OR-G-OTHER" in ov["detail"], ov
    finally:
        spark.sql(f"DELETE FROM {TEST}.pipeline_runs "
                  "WHERE pipeline_run_id='OR-G-OTHER'")

    # a stale active run (> 6h) is marked interrupted and preflight passes
    spark.sql(f"""
        INSERT INTO {TEST}.pipeline_runs
        (pipeline_run_id, job_run_id, environment, execution_mode, sources,
         processing_date, allow_external_calls, status, started_at)
        VALUES ('OR-STALE', NULL, 'test', 'dry_run', 'adzuna', NULL, false,
                'running', current_timestamp() - INTERVAL 7 HOURS)
    """)
    try:
        res2 = run_preflight(spark, params, dbutils=get_dbutils())
        assert res2["passed"] is True, res2["checks"]
        st = _prow(spark, "OR-STALE")
        assert st["status"] == "interrupted", st
    finally:
        spark.sql(f"DELETE FROM {TEST}.pipeline_runs "
                  "WHERE pipeline_run_id='OR-STALE'")
    print("OR-G OK: overlapping runs blocked; stale runs marked interrupted")


# ------------------------------------------------------------- group 8
def test_production_isolation(spark):
    # the new observability tables stay untouched in production
    for t in ("metadata.pipeline_runs", "metadata.pipeline_task_runs"):
        n = spark.sql(f"SELECT count(*) AS n FROM skillsignal.{t}").first()["n"]
        assert n == 0, (t, n)
    reg = spark.sql("SELECT snapshot_id, status FROM "
                    "skillsignal.metadata.snapshot_registry").collect()
    assert [(r["snapshot_id"], r["status"]) for r in reg] == \
        [(1797962817, "published")], reg
    ptr = spark.sql("SELECT snapshot_id FROM "
                    "skillsignal.gold.current_snapshot").collect()
    assert ptr and ptr[0]["snapshot_id"] == 1797962817, ptr
    # production data untouched by the whole suite
    for t, want in (("silver.job_postings", 50), ("silver.job_skills", 45),
                    ("silver.job_postings_history", 0),
                    ("bronze.adzuna_jobs", 50), ("bronze.remotive_jobs", 0),
                    ("gold.job_explorer_snap", 50),
                    ("quarantine.job_postings", 0),
                    ("metadata.query_manifests", 2),
                    ("metadata.posting_observations", 0)):
        n = spark.sql(f"SELECT count(*) AS n FROM skillsignal.{t}").first()["n"]
        assert n == want, (t, n, want)
    print("OR-H OK: production completely untouched by the orchestration suite")


# ------------------------------------------------------------- runner
GROUPS = [
    ("e2e_dry_run", test_e2e_dry_run),
    ("disabled_sources", test_disabled_sources),
    ("partial_ingestion", test_partial_ingestion),
    ("upstream_failure", test_upstream_failure),
    ("gold_failure_preserves_previous", test_gold_failure_preserves_previous),
    ("retry_idempotency", test_retry_idempotency),
    ("overlapping_run_prevention", test_overlapping_run_prevention),
    ("production_isolation", test_production_isolation),
]


def run_all(spark):
    tz = spark.conf.get("spark.sql.session.timeZone")
    assert tz in ("UTC", "Etc/UTC"), f"unexpected session timezone {tz}"
    # production isolation precondition (same as prior suites)
    n = spark.sql("SELECT count(*) AS n FROM "
                  "skillsignal.metadata.pipeline_runs").first()["n"]
    assert n == 0, f"production pipeline_runs not empty before tests: {n}"

    results = {}
    for name, fn in GROUPS:
        try:
            fn(spark)
            results[name] = "PASSED"
        except Exception:
            traceback.print_exc()
            results[name] = "FAILED"
    print("\n=== Orchestration test suite (Phase 8) ===")
    for name, _ in GROUPS:
        print(f"  {name}: {results[name]}")
    ok = all(v == "PASSED" for v in results.values())
    print(f"RESULT: {'ALL PASSED' if ok else 'FAILURES PRESENT'}")
    return ok
