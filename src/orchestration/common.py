"""Shared orchestration plumbing: parameter parsing, run identifiers, and
pipeline_runs / pipeline_task_runs bookkeeping (Phase 8).

Business logic lives exclusively in the existing ingestion, transformations
and gold modules — this package only orchestrates them and records evidence.
Credentials are never read, written or logged here.
"""
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from ingestion.config import (PROD_METADATA_SCHEMA, TEST_METADATA_SCHEMA,
                              PROD_BRONZE, TEST_BRONZE, silver_target_for,
                              gold_target_for)

EXECUTION_MODES = ("dry_run", "reprocess_existing", "daily_ingestion")
ENVIRONMENTS = ("prod", "test")
SUPPORTED_SOURCES = ("adzuna", "remotive")
TASK_KEYS = ("preflight_validation", "bronze_ingestion", "silver_processing",
             "gold_publication", "run_finalization")
UPSTREAM_TASK_KEYS = TASK_KEYS[:-1]  # everything except run_finalization
STALE_RUNNING_HOURS = 6  # running rows older than this are 'interrupted'

PIPELINE_RUNS_TABLE = {
    "prod": f"{PROD_METADATA_SCHEMA}.pipeline_runs",
    "test": f"{TEST_METADATA_SCHEMA}.pipeline_runs",
}
PIPELINE_TASK_RUNS_TABLE = {
    "prod": f"{PROD_METADATA_SCHEMA}.pipeline_task_runs",
    "test": f"{TEST_METADATA_SCHEMA}.pipeline_task_runs",
}


def _now() -> datetime:
    return datetime.utcnow()


def get_dbutils():
    """Best-effort dbutils handle (job/notebook runtimes provide it).
    Returns None outside those runtimes; callers must treat None as
    'cannot verify' — never as authorization."""
    try:
        from databricks.sdk.runtime import dbutils as _dbutils
        return _dbutils
    except Exception:
        return None


# ---------------------------------------------------------------- parameters

@dataclass(frozen=True)
class PipelineParams:
    pipeline_run_id: str
    environment: str
    execution_mode: str
    sources: tuple
    processing_date: str            # 'YYYY-MM-DD' or None (informational)
    allow_external_calls: bool
    snapshot_id: int = None          # explicit Gold snapshot id or None (auto)
    job_run_id: int = None          # Databricks job run id or None
    errors: tuple = ()              # lenient-parse problems, never silenced


def parse_params(raw, strict=True) -> PipelineParams:
    """Parse job task parameters into a validated PipelineParams.

    strict=True (preflight and processing tasks): invalid values raise
    ValueError. strict=False (finalization, which must never throw): invalid
    values fall back to the SAFEST option and the problem is recorded in
    .errors so it reaches the pipeline_runs row.
    """
    raw = raw or {}
    errors = []

    def _raw_str(key):
        v = raw.get(key)
        if isinstance(v, str) and not v.strip():
            return None
        return v

    # pipeline_run_id — required, identical across all tasks of a run
    pipeline_run_id = _raw_str("pipeline_run_id")
    if not pipeline_run_id:
        errors.append("pipeline_run_id is required (expected pipeline-{{job.run_id}})")
        pipeline_run_id = f"pipeline-unparsed-{uuid.uuid4().hex[:12]}"

    # environment
    environment = _raw_str("environment") or "prod"
    if environment not in ENVIRONMENTS:
        errors.append(f"environment must be one of {ENVIRONMENTS}, got {environment!r}")
        environment = "test"  # safest fallback

    # execution_mode
    mode = _raw_str("execution_mode") or "reprocess_existing"
    if mode not in EXECUTION_MODES:
        errors.append(f"execution_mode must be one of {EXECUTION_MODES}, got {mode!r}")
        mode = "dry_run"  # safest fallback

    # source selection
    sources_raw = _raw_str("sources") or "adzuna,remotive"
    sources = tuple(s for s in (p.strip() for p in str(sources_raw).split(",")) if s)
    if not sources:
        errors.append("sources selection is empty")
    bad = [s for s in sources if s not in SUPPORTED_SOURCES]
    if bad:
        errors.append(f"unknown source(s) {bad}; supported: {SUPPORTED_SOURCES}")
        sources = tuple(s for s in sources if s in SUPPORTED_SOURCES)

    # allow_external_calls — master gate, default False
    aec = _raw_str("allow_external_calls")
    allow_external_calls = str(aec).strip().lower() == "true" if aec is not None else False

    # consistency rules (design: dry_run forces test env; external calls only
    # in daily_ingestion)
    if mode == "dry_run" and environment != "test":
        errors.append("dry_run requires environment=test (isolated fixtures only)")
        if strict:
            pass  # reported by preflight as well; no silent env switch
    if allow_external_calls and mode != "daily_ingestion":
        errors.append("allow_external_calls=true is only meaningful in daily_ingestion mode")
        allow_external_calls = False

    # processing_date — informational reference date only
    processing_date = _raw_str("processing_date")
    if processing_date is not None:
        try:
            datetime.strptime(str(processing_date), "%Y-%m-%d")
        except ValueError:
            errors.append(f"processing_date must be YYYY-MM-DD, got {processing_date!r}")
            processing_date = None

    # snapshot_id — explicit Gold snapshot id for retry/repair
    snapshot_id = _raw_str("snapshot_id")
    if snapshot_id is not None:
        try:
            snapshot_id = int(snapshot_id)
        except (TypeError, ValueError):
            errors.append(f"snapshot_id must be an integer, got {snapshot_id!r}")
            snapshot_id = None

    # job_run_id — informational
    job_run_id = _raw_str("job_run_id")
    if job_run_id is not None:
        try:
            job_run_id = int(job_run_id)
        except (TypeError, ValueError):
            errors.append(f"job_run_id must be an integer, got {job_run_id!r}")
            job_run_id = None

    params = PipelineParams(
        pipeline_run_id=str(pipeline_run_id),
        environment=environment,
        execution_mode=mode,
        sources=sources,
        processing_date=str(processing_date) if processing_date else None,
        allow_external_calls=allow_external_calls,
        snapshot_id=snapshot_id,
        job_run_id=job_run_id,
        errors=tuple(errors),
    )
    if strict and errors:
        raise ValueError("; ".join(errors))
    return params


# ------------------------------------------------------------- SQL helpers

def _sql_str(value) -> str:
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def _sql_json(value) -> str:
    if value is None:
        return "NULL"
    text = json.dumps(value, sort_keys=True, default=str).replace("'", "''")
    return f"parse_json('{text}')"


def _sql_bool(value: bool) -> str:
    return "true" if value else "false"


# --------------------------------------------------- pipeline run bookkeeping

def start_pipeline_run(spark, params: PipelineParams):
    """Insert the pipeline_runs row (idempotent on pipeline_run_id)."""
    t = PIPELINE_RUNS_TABLE[params.environment]
    ts = _now().isoformat(sep=" ")
    date_expr = (f"CAST('{params.processing_date}' AS DATE)"
                 if params.processing_date else "NULL")
    spark.sql(f"""
        MERGE INTO {t} r
        USING (SELECT {_sql_str(params.pipeline_run_id)} AS pipeline_run_id) s
        ON r.pipeline_run_id = s.pipeline_run_id
        WHEN NOT MATCHED THEN INSERT
          (pipeline_run_id, job_run_id, environment, execution_mode, sources,
           processing_date, allow_external_calls, status, started_at)
        VALUES (s.pipeline_run_id, {params.job_run_id if params.job_run_id is not None else 'NULL'},
                {_sql_str(params.environment)}, {_sql_str(params.execution_mode)},
                {_sql_str(','.join(params.sources))}, {date_expr},
                {_sql_bool(params.allow_external_calls)}, 'running',
                CAST('{ts}' AS TIMESTAMP))
    """)


def record_task_start(spark, environment: str, pipeline_run_id: str, task_key: str):
    t = PIPELINE_TASK_RUNS_TABLE[environment]
    ts = _now().isoformat(sep=" ")
    spark.sql(f"""
        MERGE INTO {t} r
        USING (SELECT {_sql_str(pipeline_run_id)} AS pipeline_run_id,
                      {_sql_str(task_key)} AS task_key) s
        ON r.pipeline_run_id = s.pipeline_run_id AND r.task_key = s.task_key
        WHEN NOT MATCHED THEN INSERT
          (pipeline_run_id, task_key, environment, status, started_at)
        VALUES (s.pipeline_run_id, s.task_key, {_sql_str(environment)},
                'running', CAST('{ts}' AS TIMESTAMP))
    """)


def record_task_end(spark, environment: str, pipeline_run_id: str, task_key: str,
                     status: str, metrics=None, error=None):
    """Close a task row (idempotent update; inserts a start-less row if the
    task crashed before its own start could be recorded)."""
    t = PIPELINE_TASK_RUNS_TABLE[environment]
    ts = _now().isoformat(sep=" ")
    spark.sql(f"""
        MERGE INTO {t} r
        USING (SELECT {_sql_str(pipeline_run_id)} AS pipeline_run_id,
                      {_sql_str(task_key)} AS task_key) s
        ON r.pipeline_run_id = s.pipeline_run_id AND r.task_key = s.task_key
        WHEN MATCHED THEN UPDATE SET
          r.status = {_sql_str(status)}, r.ended_at = CAST('{ts}' AS TIMESTAMP),
          r.metrics = {_sql_json(metrics)}, r.error = {_sql_str(error)}
        WHEN NOT MATCHED THEN INSERT
          (pipeline_run_id, task_key, environment, status, started_at, ended_at, metrics, error)
        VALUES (s.pipeline_run_id, s.task_key, {_sql_str(environment)},
                {_sql_str(status)}, CAST('{ts}' AS TIMESTAMP), CAST('{ts}' AS TIMESTAMP),
                {_sql_json(metrics)}, {_sql_str(error)})
    """)


def mark_stale_interrupted(spark, environment: str, exclude_pipeline_run_id: str):
    """Interrupted-run handling: a 'running' pipeline row older than
    STALE_RUNNING_HOURS (and not the current run) is marked 'interrupted'."""
    t = PIPELINE_RUNS_TABLE[environment]
    cutoff = (_now() - timedelta(hours=STALE_RUNNING_HOURS)).isoformat(sep=" ")
    spark.sql(f"""
        UPDATE {t}
        SET status = 'interrupted'
        WHERE status = 'running'
          AND started_at < CAST('{cutoff}' AS TIMESTAMP)
          AND pipeline_run_id <> {_sql_str(exclude_pipeline_run_id)}
    """)


def pipeline_run_row(spark, environment: str, pipeline_run_id: str):
    t = PIPELINE_RUNS_TABLE[environment]
    rows = spark.sql(f"SELECT * FROM {t} WHERE pipeline_run_id = {_sql_str(pipeline_run_id)}").collect()
    return rows[0].asDict() if rows else None


def task_run_rows(spark, environment: str, pipeline_run_id: str):
    """All task rows for a pipeline run, ordered by task execution order.
    metrics (VARIANT) is cast to STRING and parsed into a dict."""
    t = PIPELINE_TASK_RUNS_TABLE[environment]
    rows = spark.sql(f"""
        SELECT task_key, status, cast(metrics AS STRING) AS metrics, error,
               started_at, ended_at
        FROM {t} WHERE pipeline_run_id = {_sql_str(pipeline_run_id)}
    """).collect()
    parsed = []
    for r in rows:
        d = r.asDict()
        if d.get("metrics"):
            try:
                d["metrics"] = json.loads(d["metrics"])
            except (TypeError, ValueError):
                d["metrics"] = {"unparseable": str(d["metrics"])[:200]}
        else:
            d["metrics"] = {}
        parsed.append(d)
    order = {k: i for i, k in enumerate(TASK_KEYS)}
    return sorted(parsed, key=lambda r: order.get(r["task_key"], 99))


def finish_pipeline_run(spark, environment: str, pipeline_run_id: str, status: str,
                        task_summary: dict, metrics: dict, error=None):
    """Close the pipeline_runs row (idempotent). Inserts a minimal row when
    preflight never got to create one (crash before start)."""
    t = PIPELINE_RUNS_TABLE[environment]
    ts = _now().isoformat(sep=" ")
    spark.sql(f"""
        MERGE INTO {t} r
        USING (SELECT {_sql_str(pipeline_run_id)} AS pipeline_run_id) s
        ON r.pipeline_run_id = s.pipeline_run_id
        WHEN MATCHED THEN UPDATE SET
          r.status = {_sql_str(status)}, r.ended_at = CAST('{ts}' AS TIMESTAMP),
          r.task_summary = {_sql_json(task_summary)}, r.metrics = {_sql_json(metrics)},
          r.error = {_sql_str(error)}
        WHEN NOT MATCHED THEN INSERT
          (pipeline_run_id, job_run_id, environment, execution_mode, sources,
           processing_date, allow_external_calls, status, started_at, ended_at,
           task_summary, metrics, error)
        VALUES (s.pipeline_run_id, NULL, {_sql_str(environment)}, 'unknown',
                NULL, NULL, false, {_sql_str(status)},
                CAST('{ts}' AS TIMESTAMP), CAST('{ts}' AS TIMESTAMP),
                {_sql_json(task_summary)}, {_sql_json(metrics)}, {_sql_str(error)})
    """)


def api_calls_for_pipeline(spark, environment: str, pipeline_run_id: str) -> int:
    """External API attempts consumed by this pipeline run's bronze tasks
    (bronze run ids are '<pipeline_run_id>-bronze-<source>')."""
    from ingestion.config import target_for
    schema = target_for(environment).metadata_schema
    from pyspark.sql import functions as F
    return (spark.table(f"{schema}.query_manifests")
            .where(F.col("run_id").startswith(f"{pipeline_run_id}-bronze-"))
            .count())
