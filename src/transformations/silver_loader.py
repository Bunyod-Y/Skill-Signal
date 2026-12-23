"""Idempotent Silver loader (Phase 6): quarantine MERGE, guarded SCD2
history insert, current-table MERGE, and job_skills replacement.

Retry safety by construction (docs/data-contracts.md section 3.1):
- valid_from / first_seen_at derive from the bronze envelope ingested_at, not
  the wall clock, so retries produce identical values.
- The history insert is guarded against double-archiving the same closed
  version (posting_key + payload_hash + valid_from).
- Observation columns are recomputed from metadata.posting_observations and
  written only when they actually differ (no increments to drift on retries).
- The quarantine MERGE matches on (posting_key, reason_code, payload_hash).
- job_skills are delete+inserted by posting_key (idempotent result).
"""
from datetime import datetime, timezone

from pyspark.sql import functions as F

from ingestion.config import SilverTarget
from transformations.silver_transform import (SILVER_COLUMNS, SKILLS_COLUMNS,
                                               build_silver_sources)

HISTORY_EXTRA_COLUMNS = ["valid_to", "closed_reason", "closed_at"]


def _ts(dt) -> str:
    return f"CAST('{dt.isoformat()}' AS TIMESTAMP)"


def run_silver_load(spark, target: SilverTarget, run_id=None, now=None) -> dict:
    """Run one Bronze -> Silver pass. Returns predicted and verified counts.

    target: a SilverTarget (silver_target_for('prod' | 'test')).
    run_id: optional bronze run filter; None = all bronze rows.
    now:    injectable clock for tests; None = current UTC time.
    """
    if now is None:
        now = datetime.now(timezone.utc)
    srcs = build_silver_sources(spark, target, run_id=run_id, now=now)
    srcs["silver"].createOrReplaceTempView("silver_source")
    srcs["quarantine"].createOrReplaceTempView("quarantine_source")
    srcs["skills"].createOrReplaceTempView("skills_source")

    p = target.job_postings_table
    h = target.job_postings_history_table
    sk = target.job_skills_table
    q = target.quarantine_table

    # --- predicted action classification (for the run report) ---
    tgt = (spark.table(p).select(
        "posting_key",
        F.col("payload_hash").alias("t_hash"),
        F.col("observation_count").alias("t_obs"),
        F.col("last_seen_at").alias("t_seen"),
        F.col("last_observed_run_id").alias("t_run")))
    s = (spark.table("silver_source").select(
        "posting_key",
        F.col("payload_hash").alias("s_hash"),
        F.col("observation_count").alias("s_obs"),
        F.col("last_seen_at").alias("s_seen"),
        F.col("last_observed_run_id").alias("s_run")))
    jj = tgt.join(s, "posting_key", "inner")
    predicted = {
        "valid": srcs["stats"]["valid"],
        "quarantined": srcs["stats"]["quarantined"],
        "quarantine_by_reason": srcs["stats"]["quarantine_by_reason"],
        "skills_rows": srcs["stats"]["skills_rows"],
        "skipped_non_adzuna": srcs["stats"]["skipped_non_adzuna"],
        "new": s.join(tgt.select("posting_key"), "posting_key", "left_anti").count(),
        "changed": jj.filter(F.col("t_hash") != F.col("s_hash")).count(),
        "observation_updates": jj.filter(
            (F.col("t_hash") == F.col("s_hash"))
            & ((F.col("t_obs") != F.col("s_obs"))
               | (F.col("t_seen") != F.col("s_seen"))
               | (F.col("t_run") != F.col("s_run")))).count(),
    }

    # 1) quarantine MERGE (idempotent on posting_key + reason_code + payload_hash)
    spark.sql(f"""
        MERGE INTO {q} t
        USING quarantine_source s
        ON t.posting_key <=> s.posting_key
           AND t.reason_code <=> s.reason_code
           AND t.payload_hash <=> s.payload_hash
        WHEN NOT MATCHED THEN INSERT
          (posting_key, source, reason_code, details, payload, payload_hash,
           bronze_run_id, quarantined_at, review_status)
        VALUES (s.posting_key, s.source, s.reason_code, s.details, s.payload,
                s.payload_hash, s.bronze_run_id, s.quarantined_at, s.review_status)
    """)

    # 2) guarded SCD2 history insert: close superseded current versions once
    cols_t = ", ".join(f"t.{c}" for c in SILVER_COLUMNS)
    ins_cols = ", ".join(SILVER_COLUMNS + HISTORY_EXTRA_COLUMNS)
    spark.sql(f"""
        INSERT INTO {h} ({ins_cols})
        SELECT {cols_t}, {_ts(now)}, 'payload_changed', {_ts(now)}
        FROM {p} t JOIN silver_source s ON t.posting_key = s.posting_key
        WHERE t.payload_hash <> s.payload_hash
          AND NOT EXISTS (SELECT 1 FROM {h} h2
                          WHERE h2.posting_key <=> t.posting_key
                            AND h2.payload_hash <=> t.payload_hash
                            AND h2.valid_from <=> t.valid_from)
    """)

    # 3) current-table MERGE: observation bump / new version / insert
    update_cols = [c for c in SILVER_COLUMNS if c not in ("posting_key", "first_seen_at")]
    upd_set = ", ".join(f"t.{c} = s.{c}" for c in update_cols)
    ins_cols = ", ".join(SILVER_COLUMNS)
    ins_vals = ", ".join(f"s.{c}" for c in SILVER_COLUMNS)
    spark.sql(f"""
        MERGE INTO {p} t
        USING silver_source s ON t.posting_key = s.posting_key
        WHEN MATCHED AND t.payload_hash = s.payload_hash
             AND (t.observation_count <> s.observation_count
                  OR t.last_seen_at <> s.last_seen_at
                  OR t.last_observed_run_id <> s.last_observed_run_id)
          THEN UPDATE SET t.last_seen_at = s.last_seen_at,
                          t.observation_count = s.observation_count,
                          t.last_observed_run_id = s.last_observed_run_id,
                          t.updated_at = s.updated_at
        WHEN MATCHED AND t.payload_hash <> s.payload_hash
          THEN UPDATE SET {upd_set}
        WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_vals})
    """)

    # 4) job_skills replacement for every source posting (idempotent result)
    sk_cols = ", ".join(SKILLS_COLUMNS)
    spark.sql(f"DELETE FROM {sk} WHERE posting_key IN (SELECT posting_key FROM skills_source)")
    spark.sql(f"INSERT INTO {sk} ({sk_cols}) SELECT {sk_cols} FROM skills_source")

    # --- verified post-state ---
    result = dict(predicted)
    result.update({
        "silver_rows": spark.table(p).count(),
        "history_rows": spark.table(h).count(),
        "skills_rows_total": spark.table(sk).count(),
        "quarantine_rows_total": spark.table(q).count(),
    })
    return result