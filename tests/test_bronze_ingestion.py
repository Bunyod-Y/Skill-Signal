"""Isolated dry-run tests for Bronze ingestion (mock fixtures only).

Runs entirely against the skillsignal.test schema: no external requests, no
credentials, no production tables touched, no production checkpoints
advanced.

Scenarios covered:
  1.  initial ingestion                     (test_lifecycle step A)
  2.  incremental ingestion                 (test_lifecycle step B)
  3.  unchanged records                     (test_lifecycle step C)
  4.  changed payloads                      (test_lifecycle steps B/D)
  5.  payload reverting to earlier value    (test_lifecycle step D)
  6.  duplicate records within a run       (test_lifecycle step F)
  7.  missing fields                        (test_lifecycle step E)
  8.  unexpected new JSON fields             (test_lifecycle step E)
  9.  API failures and rate limits          (test_failures_and_rate_limits)
  10. retry idempotency (same logical run)   (test_retry_idempotency)
  11. disabled-source enforcement           (test_disabled_source)
  12. storage-policy enforcement            (test_storage_policy)
  13. manifest outage never discards payload (test_monitoring_failure)
"""
from dataclasses import replace

from pyspark.sql import functions as F

from ingestion import config
from ingestion.adapters import MockAdapter
from ingestion.budget import BudgetGuard, StorageBlocked
from ingestion.monitoring import Monitoring
from ingestion.runner import BronzeRunner
from tests import fixtures

TEST = "skillsignal.test"
SCOPE_KEY = "gb|data engineer"


def _settings(**over):
    return replace(config.ADZUNA_SETTINGS, backoff_base_s=0.01,
                   min_request_interval_s=0, timeout_s=5, **over)


def _clean(spark):
    for t in ["bronze_adzuna_jobs", "bronze_remotive_jobs", "ingestion_runs",
              "query_manifests", "checkpoints", "posting_observations"]:
        spark.sql(f"DELETE FROM {TEST}.{t}")


def _new_run(spark, pages, run_id, settings=None, guard=None):
    settings = settings or _settings()
    guard = guard or BudgetGuard(spark, TEST)
    monitoring = Monitoring(spark, TEST, "adzuna", run_id)
    adapter = MockAdapter(settings, guard, monitoring, pages)
    runner = BronzeRunner(spark, adapter, config.target_for("test"), monitoring, guard)
    return runner, adapter


def _cnt(spark, table, where="1=1"):
    return spark.table(f"{TEST}.{table}").where(where).count()


def test_lifecycle(spark):
    _clean(spark)
    j = fixtures.adzuna_job
    j2v1 = j(2)
    j2v2 = j(2, salary_max=90000)
    steps = []

    def check(label, cond, detail=""):
        steps.append((label, bool(cond), str(detail)))

    # A. initial ingestion
    res = _new_run(spark, {SCOPE_KEY: [fixtures.adzuna_page([j(i) for i in range(1, 6)])]},
                   "TL-A")[0].run()
    check("A succeeded", res["status"] == "succeeded", res)
    check("A new=5", res["counters"]["new"] == 5, res["counters"])
    check("A bronze=5", _cnt(spark, "bronze_adzuna_jobs") == 5)
    check("A manifest=1", _cnt(spark, "query_manifests", "run_id='TL-A'") == 1)
    check("A checkpoint advanced", _cnt(spark, "checkpoints", f"scope='{SCOPE_KEY}'") == 1)
    check("A no observations", _cnt(spark, "posting_observations") == 0)

    # B. incremental: one new, one changed, one unchanged
    res = _new_run(spark, {SCOPE_KEY: [fixtures.adzuna_page([j(6), j2v2, j(1)])]},
                   "TL-B")[0].run()
    c = res["counters"]
    check("B new/changed/unchanged=1/1/1",
          (c["new"], c["changed"], c["unchanged"]) == (1, 1, 1), c)
    check("B bronze=7", _cnt(spark, "bronze_adzuna_jobs") == 7)
    check("B observation=1", _cnt(spark, "posting_observations", "run_id='TL-B'") == 1)

    # C. unchanged: same payloads again -> only observations
    res = _new_run(spark, {SCOPE_KEY: [fixtures.adzuna_page([j(6), j2v2, j(1)])]},
                   "TL-C")[0].run()
    c = res["counters"]
    check("C unchanged=3, no writes",
          (c["unchanged"], c["new"], c["changed"]) == (3, 0, 0), c)
    check("C bronze stays 7", _cnt(spark, "bronze_adzuna_jobs") == 7)
    check("C observations=3", _cnt(spark, "posting_observations", "run_id='TL-C'") == 3)

    # D. revert: payload returns to earlier historical value -> still appended
    res = _new_run(spark, {SCOPE_KEY: [fixtures.adzuna_page([j2v1])]},
                   "TL-D")[0].run()
    check("D changed=1", res["counters"]["changed"] == 1, res["counters"])
    check("D bronze=8", _cnt(spark, "bronze_adzuna_jobs") == 8)
    versions = spark.table(f"{TEST}.bronze_adzuna_jobs").where(
        F.expr("variant_get(payload, '$.id', 'string') = '2'")).count()
    check("D J2 has 3 versions", versions == 3, versions)

    # E. schema flexibility: unexpected new field + missing optional fields
    j7 = j(7, posting_channel="blog")
    j8 = j(8)
    for k in ("salary_min", "salary_max", "salary_is_predicted"):
        j8.pop(k)
    res = _new_run(spark, {SCOPE_KEY: [fixtures.adzuna_page([j7, j8])]},
                   "TL-E")[0].run()
    check("E both ingested", res["counters"]["new"] == 2, res["counters"])
    check("E bronze=10", _cnt(spark, "bronze_adzuna_jobs") == 10)
    chan = spark.table(f"{TEST}.bronze_adzuna_jobs").where(
        F.expr("variant_get(payload, '$.id', 'string') = '7'")).select(
        F.expr("variant_get(payload, '$.posting_channel', 'string')").alias("ch")).first()["ch"]
    check("E new field readable", chan == "blog", chan)

    # F. duplicate records within a run (repeated across pages)
    pages = {SCOPE_KEY: [fixtures.adzuna_page([j(1), j(9)]),
                         fixtures.adzuna_page([j(9), j(1)])]}
    res = _new_run(spark, pages, "TL-F",
                   settings=_settings(results_per_page=2, max_pages=2))[0].run()
    c = res["counters"]
    check("F fetched=4", c["fetched"] == 4, c)
    check("F new/unchanged/retry_skipped=1/1/2",
          (c["new"], c["unchanged"], c["retry_skipped"]) == (1, 1, 2), c)
    check("F bronze=11", _cnt(spark, "bronze_adzuna_jobs") == 11)
    check("F observation=1", _cnt(spark, "posting_observations", "run_id='TL-F'") == 1)

    failed = [(l, d) for l, ok, d in steps if not ok]
    return not failed, (failed if failed
                         else f"{len(steps) - len(failed)}/{len(steps)} step checks passed")


def test_failures_and_rate_limits(spark):
    _clean(spark)
    steps = []

    def check(label, cond, detail=""):
        steps.append((label, bool(cond), str(detail)))

    # transient 500 then 429 then success: retries recover, attempts logged
    pages = {SCOPE_KEY: [{"status": 500}, {"status": 429},
                         fixtures.adzuna_page([fixtures.adzuna_job(101)])]}
    runner, _ = _new_run(spark, pages, "TF-1")
    res = runner.run()
    check("retry run succeeded", res["status"] == "succeeded", res)
    check("3 attempts logged", _cnt(spark, "query_manifests", "run_id='TF-1'") == 3)
    statuses = {r["http_status"] for r in
                spark.table(f"{TEST}.query_manifests").where("run_id='TF-1'").select("http_status").collect()}
    check("statuses 500/429/200", statuses == {500, 429, 200}, statuses)
    check("bronze row written", _cnt(spark, "bronze_adzuna_jobs", "run_id='TF-1'") == 1)
    check("checkpoint advanced", _cnt(spark, "checkpoints", f"scope='{SCOPE_KEY}'") == 1)

    # persistent failure: retries exhausted -> no checkpoint advance, no writes
    pages2 = {SCOPE_KEY: [{"status": 500}] * 4}
    runner2, _ = _new_run(spark, pages2, "TF-2")
    res2 = runner2.run()
    check("failed run status", res2["status"] == "failed", res2)
    check("scope failed counted", res2["counters"]["failed"] == 1, res2["counters"])
    check("no bronze writes", _cnt(spark, "bronze_adzuna_jobs", "run_id='TF-2'") == 0)
    check("4 attempts logged", _cnt(spark, "query_manifests", "run_id='TF-2'") == 4)
    check("checkpoint NOT advanced (still 1)",
          _cnt(spark, "checkpoints", f"scope='{SCOPE_KEY}'") == 1)

    failed = [(l, d) for l, ok, d in steps if not ok]
    return not failed, (failed if failed
                         else f"{len(steps) - len(failed)}/{len(steps)} step checks passed")


def test_retry_idempotency(spark):
    _clean(spark)
    steps = []

    def check(label, cond, detail=""):
        steps.append((label, bool(cond), str(detail)))

    pages = {SCOPE_KEY: [fixtures.adzuna_page([fixtures.adzuna_job(1),
                                              fixtures.adzuna_job(2)])]}
    r1 = _new_run(spark, pages, "TX")[0].run()
    r2 = _new_run(spark, pages, "TX")[0].run()  # same logical run_id retried
    check("first run new=2", r1["counters"]["new"] == 2, r1["counters"])
    c2 = r2["counters"]
    check("retried run wrote nothing",
          (c2["new"], c2["changed"], c2["unchanged"], c2["retry_skipped"]) == (0, 0, 0, 2), c2)
    check("bronze still 2", _cnt(spark, "bronze_adzuna_jobs") == 2)
    check("single run row", _cnt(spark, "ingestion_runs", "run_id='TX'") == 1)
    check("run row succeeded",
          _cnt(spark, "ingestion_runs", "run_id='TX' AND status='succeeded'") == 1)
    check("no observations for run", _cnt(spark, "posting_observations", "run_id='TX'") == 0)

    failed = [(l, d) for l, ok, d in steps if not ok]
    return not failed, (failed if failed
                         else f"{len(steps) - len(failed)}/{len(steps)} step checks passed")


def test_disabled_source(spark):
    _clean(spark)
    spark.sql(f"UPDATE {TEST}.api_request_budget SET active=false WHERE source='adzuna'")
    try:
        guard = BudgetGuard(spark, TEST)
        runner, adapter = _new_run(
            spark, {SCOPE_KEY: [fixtures.adzuna_page([fixtures.adzuna_job(1)])]},
            "TD", guard=guard)
        res = runner.run()
        ok = (res["status"] == "failed"
              and adapter.call_count == 0
              and _cnt(spark, "query_manifests") == 0
              and _cnt(spark, "bronze_adzuna_jobs") == 0
              and _cnt(spark, "checkpoints") == 0)
        return ok, {"status": res["status"], "call_count": adapter.call_count,
                    "res": res}
    finally:
        spark.sql(f"UPDATE {TEST}.api_request_budget SET active=true WHERE source='adzuna'")


def test_storage_policy(spark):
    _clean(spark)
    spark.sql(f"UPDATE {TEST}.source_policies SET payload_storage_allowed=false "
              f"WHERE source='adzuna'")
    try:
        guard = BudgetGuard(spark, TEST)
        runner, adapter = _new_run(
            spark, {SCOPE_KEY: [fixtures.adzuna_page([fixtures.adzuna_job(1)])]},
            "TS", guard=guard)
        raised = False
        try:
            runner.run()
        except StorageBlocked:
            raised = True
        ok = (raised and adapter.call_count == 0
              and _cnt(spark, "query_manifests") == 0
              and _cnt(spark, "bronze_adzuna_jobs") == 0)
        return ok, {"raised": raised, "call_count": adapter.call_count}
    finally:
        spark.sql(f"UPDATE {TEST}.source_policies SET payload_storage_allowed=true "
                  f"WHERE source='adzuna'")


def test_monitoring_failure(spark):
    """A manifest write failure must NOT discard a successfully received
    payload: records are still ingested and the outage is surfaced on the
    run record (status forced to partial)."""
    _clean(spark)
    steps = []

    def check(label, cond, detail=""):
        steps.append((label, bool(cond), str(detail)))

    class BrokenManifestMonitoring(Monitoring):
        def log_query(self, *args, **kwargs):
            raise RuntimeError("simulated query_manifests outage")

    guard = BudgetGuard(spark, TEST)
    monitoring = BrokenManifestMonitoring(spark, TEST, "adzuna", "TM")
    adapter = MockAdapter(_settings(), guard, monitoring,
                          {SCOPE_KEY: [fixtures.adzuna_page(
                              [fixtures.adzuna_job(i) for i in range(1, 6)])]})
    runner = BronzeRunner(spark, adapter, config.target_for("test"), monitoring, guard)
    res = runner.run()

    check("records still ingested (new=5)", res["counters"]["new"] == 5, res["counters"])
    check("bronze=5 despite outage", _cnt(spark, "bronze_adzuna_jobs", "run_id='TM'") == 5)
    check("status partial", res["status"] == "partial", res["status"])
    check("manifest errors surfaced", bool(res.get("manifest_errors")), res.get("manifest_errors"))
    run_row = (spark.table(f"{TEST}.ingestion_runs").where("run_id='TM'")
               .select("status", "error_summary").first())
    check("run row records outage",
          run_row is not None and run_row["status"] == "partial"
          and "manifest logging failures" in (run_row["error_summary"] or ""),
          run_row.asDict() if run_row is not None else None)
    check("no manifest rows (outage)", _cnt(spark, "query_manifests", "run_id='TM'") == 0)
    check("checkpoint advanced (scope fully fetched)",
          _cnt(spark, "checkpoints", f"scope='{SCOPE_KEY}'") == 1)

    failed = [(l, d) for l, ok, d in steps if not ok]
    return not failed, (failed if failed
                        else f"{len(steps) - len(failed)}/{len(steps)} step checks passed")


def run_all(spark):
    """Execute every dry-run test group; returns and prints the summary."""
    # defensive: restore default test-env config regardless of earlier failures
    spark.sql(f"UPDATE {TEST}.api_request_budget SET active=true")
    spark.sql(f"UPDATE {TEST}.source_policies SET payload_storage_allowed=true")

    tests = [
        ("lifecycle: initial/incremental/unchanged/changed/revert/duplicates/schema-flexibility",
         test_lifecycle),
        ("failures, rate limits, checkpoint gating", test_failures_and_rate_limits),
        ("retry idempotency (same logical run_id)", test_retry_idempotency),
        ("disabled-source enforcement", test_disabled_source),
        ("storage-policy enforcement", test_storage_policy),
        ("manifest outage never discards payload", test_monitoring_failure),
    ]
    results = {}
    for name, fn in tests:
        try:
            ok, notes = fn(spark)
        except Exception as exc:  # noqa: BLE001 - report, don't abort the suite
            ok, notes = False, f"unexpected {type(exc).__name__}: {exc}"
        results[name] = {"pass": bool(ok), "notes": str(notes)}
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + ("" if ok else f"\n      -> {notes}"))
    passed = sum(1 for r in results.values() if r["pass"])
    print(f"\n{passed}/{len(results)} test groups passed")
    return results
