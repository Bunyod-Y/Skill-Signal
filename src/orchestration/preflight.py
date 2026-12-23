"""Preflight validation (Phase 8): gate the pipeline BEFORE any processing.

Every check is evidence-based and fails closed: an unknown state is a
failure, never an authorization. An unknown API allowance is not treated as
permission to make requests. Secrets are checked for EXISTENCE only —
values are never read, written or logged.
"""
from pyspark.sql import functions as F

from ingestion.config import (PROD_BRONZE, TEST_BRONZE, PROD_METADATA_SCHEMA,
                              TEST_METADATA_SCHEMA, silver_target_for,
                              gold_target_for)
from transformations.silver_transform import (SILVER_COLUMNS, SKILLS_COLUMNS,
                                              QUARANTINE_COLUMNS)
from transformations.silver_loader import HISTORY_EXTRA_COLUMNS
from orchestration.common import (SUPPORTED_SOURCES, PIPELINE_RUNS_TABLE,
                                  PIPELINE_TASK_RUNS_TABLE, mark_stale_interrupted)

SECRET_SCOPE = "skillsignal"
REQUIRED_SECRET_KEYS = ("adzuna_app_id", "adzuna_app_key")


def _table_columns(spark, name):
    """Column list, or None when the table cannot be read (missing/forbidden)."""
    try:
        return spark.table(name).columns
    except Exception:
        return None


def _required_tables(env):
    bronze = list((PROD_BRONZE if env == "prod" else TEST_BRONZE).values())
    silver_t = silver_target_for(env)
    gold_t = gold_target_for(env)
    meta = PROD_METADATA_SCHEMA if env == "prod" else TEST_METADATA_SCHEMA
    return sorted(set(
        bronze
        + [silver_t.job_postings_table, silver_t.job_postings_history_table,
           silver_t.job_skills_table, silver_t.quarantine_table,
           gold_t.job_explorer_table, gold_t.role_metrics_table,
           gold_t.skill_metrics_table, gold_t.source_coverage_table,
           gold_t.current_snapshot_table,
           f"{meta}.role_aliases", f"{meta}.skill_dictionary",
           f"{meta}.api_request_budget", f"{meta}.source_policies",
           f"{meta}.ingestion_runs", f"{meta}.query_manifests",
           f"{meta}.checkpoints", f"{meta}.posting_observations",
           f"{meta}.snapshot_registry",
           PIPELINE_RUNS_TABLE[env], PIPELINE_TASK_RUNS_TABLE[env]]
    ))


def _check_parameters(params):
    errors = list(params.errors)
    if params.execution_mode == "dry_run" and params.environment != "test":
        errors.append("dry_run requires environment=test")
    if not params.sources:
        errors.append("empty source selection")
    return (not errors, "; ".join(errors) if errors
            else f"env={params.environment} mode={params.execution_mode} "
                 f"sources={','.join(params.sources)} "
                 f"allow_external_calls={params.allow_external_calls}")


def _check_tables(spark, env):
    missing = [t for t in _required_tables(env) if _table_columns(spark, t) is None]
    return (not missing,
            f"all {len(_required_tables(env))} required tables present"
            if not missing else f"missing/unreadable: {missing}")


def _check_silver_schema(spark, env):
    t = silver_target_for(env)
    expected = {
        t.job_postings_table: list(SILVER_COLUMNS),
        t.job_postings_history_table: list(SILVER_COLUMNS) + list(HISTORY_EXTRA_COLUMNS),
        t.job_skills_table: list(SKILLS_COLUMNS),
        t.quarantine_table: list(QUARANTINE_COLUMNS),
    }
    mismatches = []
    for table, want in expected.items():
        got = _table_columns(spark, table)
        if got != want:
            if got is None:
                mismatches.append(f"{table}: unreadable")
            else:
                missing = [c for c in want if c not in got]
                extra = [c for c in got if c not in want]
                mismatches.append(
                    f"{table}: order/content differs (missing={missing}, unexpected={extra})")
    return (not mismatches, "table schemas match the code contract (SILVER/SKILLS/QUARANTINE columns)"
            if not mismatches else "; ".join(mismatches))


def _check_gold_schema(spark):
    """Production Gold tables vs test mirrors — drift check (read-only)."""
    prod, test = gold_target_for("prod"), gold_target_for("test")
    pairs = [(prod.job_explorer_table, test.job_explorer_table),
             (prod.role_metrics_table, test.role_metrics_table),
             (prod.skill_metrics_table, test.skill_metrics_table),
             (prod.source_coverage_table, test.source_coverage_table),
             (prod.current_snapshot_table, test.current_snapshot_table),
             (prod.registry_table, test.registry_table)]
    drift = []
    for p, m in pairs:
        pc, tc = _table_columns(spark, p), _table_columns(spark, m)
        if pc != tc:
            drift.append(f"{p.rsplit('.', 1)[-1]}: prod={pc} test={tc}")
    return (not drift, "production Gold tables match test mirrors (no drift)"
            if not drift else "; ".join(drift))


def _check_dictionaries(spark, env):
    meta = PROD_METADATA_SCHEMA if env == "prod" else TEST_METADATA_SCHEMA
    problems = []
    counts = {}
    for table in ("role_aliases", "skill_dictionary"):
        try:
            n = spark.table(f"{meta}.{table}").count()
        except Exception as exc:
            problems.append(f"{table}: unreadable ({type(exc).__name__})")
            continue
        counts[table] = n
        if n == 0:
            problems.append(f"{table}: empty — classification rules unavailable")
    return (not problems, f"role_aliases={counts.get('role_aliases')} rows, "
            f"skill_dictionary={counts.get('skill_dictionary')} rows"
            if not problems else "; ".join(problems))


def _check_source_config(spark, env):
    meta = PROD_METADATA_SCHEMA if env == "prod" else TEST_METADATA_SCHEMA
    budget = {r["source"]: r.asDict() for r in spark.table(f"{meta}.api_request_budget").collect()}
    policies = {r["source"]: r.asDict() for r in spark.table(f"{meta}.source_policies").collect()}
    problems = []
    for source in SUPPORTED_SOURCES:
        if source not in budget:
            problems.append(f"{source}: no api_request_budget row")
        if source not in policies:
            problems.append(f"{source}: no source_policies row")
    # informational only: an INACTIVE source is the expected safe state and
    # is never a preflight failure; an unknown allowance is not authorization.
    state = {s: {"budget_active": bool(budget.get(s, {}).get("active")),
                 "storage_allowed": bool(policies.get(s, {}).get("payload_storage_allowed"))}
             for s in SUPPORTED_SOURCES}
    return (not problems,
            f"configured for both sources; state={state}"
            if not problems else "; ".join(problems))


def _check_secrets(dbutils):
    if dbutils is None:
        return False, ("dbutils unavailable in this runtime — cannot verify "
                       "secret existence; refusing to proceed")
    try:
        listed = {k.key for k in dbutils.secrets.list(scope=SECRET_SCOPE)}
    except Exception as exc:
        return False, f"cannot list secret scope '{SECRET_SCOPE}': {type(exc).__name__}: {str(exc)[:120]}"
    missing = [k for k in REQUIRED_SECRET_KEYS if k not in listed]
    return (not missing,
            f"scope '{SECRET_SCOPE}' has all required keys (existence only, values never read)"
            if not missing else f"scope '{SECRET_SCOPE}' missing keys: {missing}")


def _check_no_overlapping_run(spark, env, pipeline_run_id):
    # interrupted-run handling first: stale 'running' rows become 'interrupted'
    mark_stale_interrupted(spark, env, exclude_pipeline_run_id=pipeline_run_id)
    t = PIPELINE_RUNS_TABLE[env]
    active = [r["pipeline_run_id"] for r in spark.sql(f"""
        SELECT pipeline_run_id FROM {t}
        WHERE status = 'running' AND environment = {_env_literal(env)}
          AND pipeline_run_id <> '{pipeline_run_id.replace("'", "''")}'
    """).collect()]
    return (not active,
            "no overlapping production run"
            if not active else f"overlapping active run(s): {active}")


def _env_literal(env):
    return "'" + env.replace("'", "''") + "'"


def run_preflight(spark, params, dbutils=None) -> dict:
    """Run all preflight checks. Returns {'passed': bool, 'checks': {name: {passed, detail}}}.
    Any check exception is captured as a failed check — preflight never crashes
    the task before its result can be recorded."""
    checks = {}

    def add(name, fn):
        try:
            passed, detail = fn()
        except Exception as exc:
            passed, detail = False, f"{type(exc).__name__}: {str(exc)[:200]}"
        checks[name] = {"passed": bool(passed), "detail": str(detail)[:1000]}

    add("parameters_valid", lambda: _check_parameters(params))
    add("secrets_exist", lambda: _check_secrets(dbutils))
    add("required_tables_exist", lambda: _check_tables(spark, params.environment))
    add("silver_schema_compatible", lambda: _check_silver_schema(spark, params.environment))
    add("gold_schema_no_drift", lambda: _check_gold_schema(spark))
    add("dictionaries_non_empty", lambda: _check_dictionaries(spark, params.environment))
    add("source_config_rows", lambda: _check_source_config(spark, params.environment))
    add("no_overlapping_run",
        lambda: _check_no_overlapping_run(spark, params.environment, params.pipeline_run_id))

    return {"passed": all(c["passed"] for c in checks.values()), "checks": checks}
