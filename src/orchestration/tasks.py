"""Pipeline task wrappers (Phase 8): thin orchestration ONLY.

Each wrapper reuses the existing Bronze runner, Silver loader and Gold
publisher — no business logic is duplicated here. Every wrapper records its
own pipeline_task_runs row (start, then end with metrics or error) before
raising, so run_finalization always has evidence to close the pipeline run.

Failure semantics (docs/architecture.md, Phase 8 design):
- partial ingestion  -> task SUCCEEDS with a partial flag; pipeline continues.
- every attempted source failed -> bronze task FAILS.
- Silver failure      -> task FAILS; Gold is skipped by the job graph.
- Gold failure         -> task FAILS; previous published snapshot keeps serving.
- reprocess_existing  -> no bronze fetch at all (recorded, zero external calls).
"""
from pyspark.sql import functions as F

from ingestion.adapters import (MockAdapter, AdzunaAdapter, RemotiveAdapter,
                                adzuna_credentials_provider)
from ingestion.budget import BudgetGuard, BudgetBlocked, StorageBlocked
from ingestion.config import (target_for, silver_target_for, gold_target_for,
                               ADZUNA_SETTINGS, REMOTIVE_SETTINGS)
from ingestion.monitoring import Monitoring
from ingestion.runner import BronzeRunner
from transformations.silver_loader import run_silver_load
from gold.publisher import run_gold_publication, GoldPublicationFailed

from orchestration.common import (PipelineParams, parse_params, UPSTREAM_TASK_KEYS,
                                  start_pipeline_run, record_task_start, record_task_end,
                                  mark_stale_interrupted, task_run_rows,
                                  finish_pipeline_run, api_calls_for_pipeline)


class PreflightTaskError(RuntimeError):
    """Preflight failed; downstream tasks must be skipped."""


class BronzeTaskError(RuntimeError):
    """Bronze ingestion failed completely (no data path forward)."""


class GoldTaskError(RuntimeError):
    """Gold publication failed; previous published snapshot still serving."""


def _execute_task(spark, params, task_key, fn):
    """Record start/end around fn; record failure and re-raise."""
    record_task_start(spark, params.environment, params.pipeline_run_id, task_key)
    try:
        metrics = fn() or {}
        record_task_end(spark, params.environment, params.pipeline_run_id,
                        task_key, "succeeded", metrics=metrics)
        return metrics
    except Exception as exc:
        record_task_end(spark, params.environment, params.pipeline_run_id,
                        task_key, "failed",
                        metrics={"error_class": type(exc).__name__},
                        error=f"{type(exc).__name__}: {str(exc)[:900]}")
        raise


# ------------------------------------------------------------------ preflight

def run_preflight_task(spark, params, dbutils=None):
    """Validate the pipeline before any processing. Fails closed."""
    from orchestration.preflight import run_preflight
    start_pipeline_run(spark, params)

    def _run():
        result = run_preflight(spark, params, dbutils=dbutils)
        if not result["passed"]:
            raise PreflightTaskError(
                "preflight failed: " + "; ".join(
                    f"{name}: {c['detail']}" for name, c in result["checks"].items()
                    if not c["passed"]))
        return {"checks": result["checks"]}

    return _execute_task(spark, params, "preflight_validation", _run)


# --------------------------------------------------------------------- bronze

def _active_role_aliases(spark, metadata_schema):
    df = spark.table(f"{metadata_schema}.role_aliases").where(F.col("active"))
    return [r["alias"] for r in df.select("alias").collect()]


def _daily_source_eligibility(guard, params, source):
    """Eligibility for an external call in daily_ingestion mode. An unknown
    or inactive state is a recorded SKIP, never authorization."""
    if not params.allow_external_calls:
        return False, "allow_external_calls=false — external requests disabled"
    try:
        guard.check_storage(source)
    except StorageBlocked as exc:
        return False, f"storage policy: {exc}"
    try:
        guard.check_request(source)
    except BudgetBlocked as exc:
        return False, f"budget: {exc}"
    return True, "eligible"


def run_bronze_task(spark, params, dbutils=None, mock_pages=None):
    """Bronze ingestion per execution mode. Reuses BronzeRunner only."""
    ingest_target = target_for(params.environment)

    def _run():
        if params.execution_mode == "reprocess_existing":
            return {
                "action": "no_fetch",
                "reason": "reprocess_existing: existing Bronze only; zero external calls",
                "sources": {s: "skipped_no_fetch" for s in params.sources},
                "api_calls_used": 0,
            }

        guard = BudgetGuard(spark, ingest_target.metadata_schema)
        results = {}
        attempted = failed_sources = 0
        partial = False

        for source in params.sources:
            settings = ADZUNA_SETTINGS if source == "adzuna" else REMOTIVE_SETTINGS
            bronze_run_id = f"{params.pipeline_run_id}-bronze-{source}"
            monitoring = Monitoring(spark, ingest_target.metadata_schema,
                                    source, bronze_run_id)

            if params.execution_mode == "dry_run":
                # isolated test fixtures only; env must be test (preflight enforces)
                adapter = MockAdapter(settings, guard, monitoring,
                                       (mock_pages or {}).get(source, {}))
            else:  # daily_ingestion
                eligible, reason = _daily_source_eligibility(guard, params, source)
                if not eligible:
                    results[source] = {"status": "skipped", "reason": reason}
                    continue
                if source == "adzuna":
                    if dbutils is None:
                        raise BronzeTaskError(
                            "adzuna eligible but dbutils unavailable — cannot "
                            "construct the credentials provider; refusing to fetch")
                    adapter = AdzunaAdapter(
                        settings, guard, monitoring,
                        role_aliases=_active_role_aliases(spark, ingest_target.metadata_schema),
                        credentials_provider=adzuna_credentials_provider(dbutils))
                else:
                    adapter = RemotiveAdapter(settings, guard, monitoring)

            attempted += 1
            runner = BronzeRunner(spark, adapter, ingest_target, monitoring, guard)
            res = runner.run()
            results[source] = {
                "status": res["status"],
                "bronze_run_id": bronze_run_id,
                "counters": res["counters"],
                "scope_errors": res["scope_errors"],
                "manifest_errors": res["manifest_errors"],
            }
            if res["status"] == "partial":
                partial = True
            if res["status"] == "failed":
                failed_sources += 1

        metrics = {
            "action": "ingest",
            "mode": params.execution_mode,
            "sources": results,
            "partial": partial,
            "api_calls_used": api_calls_for_pipeline(
                spark, params.environment, params.pipeline_run_id),
        }
        if attempted and failed_sources == attempted:
            raise BronzeTaskError(
                f"all attempted source ingestions failed: {sorted(results)}")
        return metrics

    return _execute_task(spark, params, "bronze_ingestion", _run)


# --------------------------------------------------------------------- silver

def run_silver_task(spark, params):
    """Bronze -> Silver pass over ALL latest versions (idempotent by design)."""

    def _run():
        target = silver_target_for(params.environment)
        res = run_silver_load(spark, target)
        return {"mode": params.execution_mode, "silver_load": res}

    return _execute_task(spark, params, "silver_processing", _run)


# ------------------------------------------------------------------------ gold

def _published_snapshot_matches_silver(spark, target, snapshot_id) -> bool:
    """Null-safe comparison of current Silver against the published snapshot
    over ALL Gold-served columns -> skip-if-unchanged (no unnecessary
    snapshots on no-data-change runs)."""
    served = [c for c in spark.table(target.job_explorer_table).columns
              if c != "snapshot_id"]
    preds = " OR ".join(f"NOT (s.`{c}` <=> g.`{c}`)" for c in served)
    n = spark.sql(f"""
        SELECT count(*) AS n FROM (
          SELECT s.posting_key AS s_pk, g.posting_key AS g_pk
          FROM {target.job_postings_table} s
          FULL OUTER JOIN (SELECT * FROM {target.job_explorer_table}
                           WHERE snapshot_id = {int(snapshot_id)}) g
            ON s.posting_key = g.posting_key
          WHERE s.posting_key IS NULL OR g.posting_key IS NULL OR {preds}
        )
    """).first()["n"]
    return int(n) == 0


def run_gold_task(spark, params):
    """Publish a Gold snapshot ONLY when Silver content actually changed."""

    def _run():
        target = gold_target_for(params.environment)
        silver_n = spark.table(target.job_postings_table).count()
        pointer = spark.sql(
            f"SELECT snapshot_id FROM {target.current_snapshot_table}").collect()
        has_pointer = len(pointer) > 0

        if silver_n == 0:
            if has_pointer:
                return {"action": "skipped_empty_silver",
                        "published_snapshot_id": pointer[0]["snapshot_id"],
                        "reason": "no Silver content; previous published snapshot still serving"}
            raise GoldTaskError(
                "Gold publication attempted with empty Silver and no published snapshot")

        if has_pointer:
            sid = pointer[0]["snapshot_id"]
            if _published_snapshot_matches_silver(spark, target, sid):
                return {"action": "skipped_unchanged",
                        "published_snapshot_id": sid,
                        "reason": "Silver content identical to the published snapshot — no new snapshot"}

        res = run_gold_publication(
            spark, target, snapshot_id=params.snapshot_id,
            run_id=f"{params.pipeline_run_id}-gold")
        if res.get("status") != "published":
            raise GoldTaskError(
                f"gold publication failed (registry status={res.get('status')}); "
                "previous published snapshot unchanged")
        return {"action": "published",
                "snapshot_id": res["snapshot_id"],
                "published_at": str(res.get("published_at")),
                "row_counts": res.get("row_counts"),
                "post_publish": res.get("post_publish")}

    return _execute_task(spark, params, "gold_publication", _run)


# ---------------------------------------------------------------- finalization

def run_finalization_task(spark, raw_params):
    """Close the pipeline run. Runs after EVERY outcome (all_done dependency).
    NEVER raises: all bookkeeping is best-effort and wrapped in try/except."""
    try:
        params = (raw_params if isinstance(raw_params, PipelineParams)
                  else parse_params(raw_params, strict=False))
        env = params.environment
        prid = params.pipeline_run_id
        record_task_start(spark, env, prid, "run_finalization")

        try:
            rows = task_run_rows(spark, env, prid)
            recorded = {r["task_key"] for r in rows} - {"run_finalization"}
            for key in UPSTREAM_TASK_KEYS:
                if key not in recorded:
                    record_task_end(spark, env, prid, key, "skipped",
                                    metrics={"reason": "not executed (upstream failure or skipped)"})
            rows = task_run_rows(spark, env, prid)

            summary = {r["task_key"]: r["status"] for r in rows
                       if r["task_key"] != "run_finalization"}
            by_key = {r["task_key"]: r for r in rows}
            failed_rows = [r for r in rows
                           if r["status"] == "failed" and r["task_key"] != "run_finalization"]
            primary_error = failed_rows[0]["error"] if failed_rows else None
            if primary_error is None and params.errors:
                primary_error = "invalid parameters: " + "; ".join(params.errors)

            bronze_metrics = (by_key.get("bronze_ingestion") or {}).get("metrics") or {}
            partial = bool(bronze_metrics.get("partial"))

            statuses = set(summary.values())
            if "failed" in statuses or params.errors:
                status = "failed"
            elif "skipped" in statuses:
                status = "failed"  # a skipped upstream task implies a broken chain
            elif partial:
                status = "partial"
            else:
                status = "succeeded"

            rollup = {
                "api_calls_used": api_calls_for_pipeline(spark, env, prid),
                "tasks": {r["task_key"]: {"status": r["status"],
                                          "metrics": r.get("metrics")}
                          for r in rows if r["task_key"] != "run_finalization"},
                "param_errors": list(params.errors) or None,
            }

            mark_stale_interrupted(spark, env, exclude_pipeline_run_id=prid)
            finish_pipeline_run(spark, env, prid, status,
                                task_summary=summary, metrics=rollup,
                                error=primary_error)
            record_task_end(spark, env, prid, "run_finalization", "succeeded",
                            metrics={"pipeline_status": status})
            return {"pipeline_run_id": prid, "status": status,
                    "task_summary": summary, "error": primary_error}
        except Exception as exc:
            # last-ditch close: the pipeline row must not stay 'running'
            try:
                finish_pipeline_run(spark, env, prid, "failed", {},
                                    error=f"finalization error: {type(exc).__name__}: {str(exc)[:500]}")
            except Exception:
                pass
            record_task_end(spark, env, prid, "run_finalization", "failed",
                            metrics={"error_class": type(exc).__name__},
                            error=f"{type(exc).__name__}: {str(exc)[:900]}")
            return {"pipeline_run_id": prid, "status": "finalization_failed"}
    except Exception as exc:  # even param parsing failed — nothing else is safe
        print(f"run_finalization: catastrophic failure: {type(exc).__name__}: {exc}")
        return {"pipeline_run_id": None, "status": "finalization_failed"}
