"""Bronze ingestion runner: envelope writes, hash versioning, observation.

Semantics:
- posting identity: adzuna = "adzuna:{country}:{id}" (country endpoint kept
  in the key until global uniqueness is verified); remotive = "remotive:{id}".
- a record is appended to Bronze only when its canonical-JSON hash differs
  from the LATEST stored version of the same identity (compared against the
  latest version, not history). A payload reverting to an earlier historical
  value still counts as changed and is preserved as a new version.
- unchanged postings produce exactly one lightweight observation row per
  (run_id, posting_key) - no payload duplication.
- a stable logical run_id makes retried runs idempotent: bronze rows and
  observations already written by this run_id are detected and skipped.
- checkpoints advance per scope ONLY after the entire scope (all pages) was
  fetched and processed successfully; incomplete pagination or failed
  requests never advance a checkpoint.
"""
import json
from datetime import datetime

from pyspark.sql import functions as F

from .adapters import SourceRequestError
from .budget import BudgetBlocked
from .hashing import payload_hash


class BronzeRunner:
    def __init__(self, spark, adapter, target, monitoring, budget_guard):
        self.spark = spark
        self.adapter = adapter
        self.target = target
        self.monitoring = monitoring
        self.guard = budget_guard
        self.source = adapter.settings.name
        self.bronze_table = target.bronze_tables[self.source]

    # ---------- main ----------
    def run(self):
        # Storage-permission gate before ANY fetch: fail fast, collect nothing.
        self.guard.check_storage(self.source)
        self.monitoring.start_run()
        counters = {"fetched": 0, "filtered": 0, "new": 0, "changed": 0,
                    "unchanged": 0, "retry_skipped": 0, "failed": 0}
        roles = self._active_aliases()
        latest = self._load_latest_hashes()
        existing_this_run = self._load_run_keys()       # (posting_key, hash) already in Bronze for this run_id
        observed_this_run = self._load_observed_keys()  # postings already observed by this run_id
        buffer = []
        new_observations = set()
        scope_errors = []
        scopes = list(self.adapter.scopes())
        for scope in scopes:
            try:
                for page, records in self.adapter.fetch_scope(scope):
                    counters["fetched"] += len(records)
                    for rec in records:
                        key = self._posting_key(rec, scope)
                        h = payload_hash(rec)
                        if not self._relevant(rec, roles):
                            counters["filtered"] += 1
                        elif (key, h) in existing_this_run:
                            counters["retry_skipped"] += 1
                        elif key not in latest:
                            counters["new"] += 1
                            buffer.append(self._envelope_row(rec, scope, page))
                            existing_this_run.add((key, h))
                        elif h == latest[key]:
                            if key in observed_this_run:
                                counters["retry_skipped"] += 1
                            else:
                                counters["unchanged"] += 1
                                new_observations.add(key)
                                observed_this_run.add(key)
                        else:  # differs from latest, even if it matches an older version
                            counters["changed"] += 1
                            buffer.append(self._envelope_row(rec, scope, page))
                            existing_this_run.add((key, h))
            except (SourceRequestError, BudgetBlocked) as exc:
                counters["failed"] += 1
                scope_errors.append(f"{self._scope_key(scope)}: {exc}")
                continue  # checkpoint NOT advanced for this scope
            self.monitoring.advance_checkpoint(scope, {
                "max_days_old": self.adapter.settings.max_days_old,
                "results_per_page": self.adapter.settings.results_per_page,
            })
        if buffer:
            self._append_envelope(buffer)
        if new_observations:
            self.monitoring.record_observations(new_observations)
        failed = len(scope_errors)
        status = ("succeeded" if failed == 0
                  else "failed" if failed == len(scopes)
                  else "partial")
        notes = list(scope_errors)
        if self.adapter.manifest_errors:
            notes.append("manifest logging failures: " + "; ".join(self.adapter.manifest_errors))
            if status == "succeeded":
                status = "partial"  # data complete, bookkeeping incomplete
        self.monitoring.finish_run(status, counters, "; ".join(notes) or None)
        return {"status": status, "counters": counters, "scope_errors": scope_errors,
                "manifest_errors": list(self.adapter.manifest_errors)}

    # ---------- bronze writes ----------
    def _envelope_row(self, rec, scope, page):
        ctx = {
            "country": scope.get("country"),
            "role_alias": scope.get("role_alias"),
            "page": page,
            "results_per_page": self.adapter.settings.results_per_page,
            "max_days_old": self.adapter.settings.max_days_old,
        }
        return (self.monitoring.run_id, self.source, datetime.utcnow(),
                json.dumps(ctx), json.dumps(rec), payload_hash(rec))

    def _append_envelope(self, rows):
        schema = ("run_id STRING, source STRING, ingested_at TIMESTAMP, "
                  "request_context STRING, payload STRING, payload_hash STRING")
        df = self.spark.createDataFrame(rows, schema)
        df = (df.withColumn("request_context", F.parse_json("request_context"))
                .withColumn("payload", F.parse_json("payload")))
        df.write.mode("append").saveAsTable(self.bronze_table)

    # ---------- identity ----------
    def _posting_key(self, rec, scope):
        rid = str(rec.get("id"))
        if self.source == "adzuna":
            return f"adzuna:{scope['country']}:{rid}"
        return f"remotive:{rid}"

    def _key_from(self, country, job_id):
        if self.source == "adzuna":
            return f"adzuna:{country}:{job_id}"
        return f"remotive:{job_id}"

    # ---------- bronze reads ----------
    def _read_bronze(self):
        return self.spark.table(self.bronze_table)

    def _identity_rows(self, df):
        rows = df.select(
            F.expr("variant_get(request_context, '$.country', 'string')").alias("country"),
            F.expr("variant_get(payload, '$.id', 'string')").alias("job_id"),
            F.col("payload_hash"), F.col("ingested_at"))
        out = []
        for r in rows.collect():
            if r["job_id"] is None:
                continue
            out.append((self._key_from(r["country"], r["job_id"]),
                        r["payload_hash"], r["ingested_at"]))
        return out

    def _load_latest_hashes(self):
        """posting_key -> hash of the LATEST stored version."""
        df = self._read_bronze()
        if df.isEmpty():
            return {}
        latest = {}
        for key, h, ts in self._identity_rows(df):
            cur = latest.get(key)
            if cur is None or (ts, h) > (cur[1], cur[0]):
                latest[key] = (h, ts)
        return {k: v[0] for k, v in latest.items()}

    def _load_run_keys(self):
        df = self._read_bronze().where(F.col("run_id") == self.monitoring.run_id)
        if df.isEmpty():
            return set()
        return {(key, h) for key, h, _ts in self._identity_rows(df)}

    def _load_observed_keys(self):
        df = (self.spark.table(f"{self.target.metadata_schema}.posting_observations")
              .where(F.col("run_id") == self.monitoring.run_id))
        return {r["posting_key"] for r in df.select("posting_key").collect()}

    # ---------- config-driven filters ----------
    def _active_aliases(self):
        df = (self.spark.table(f"{self.target.metadata_schema}.role_aliases")
              .where(F.col("active")))
        return [r["alias"] for r in df.select("alias").collect()]

    def _relevant(self, rec, roles):
        """Conservative in-memory title filter limiting collection to data roles."""
        title = (rec.get("title") or "").lower()
        return any(a in title for a in roles)

    def _scope_key(self, scope):
        country, alias = scope.get("country"), scope.get("role_alias")
        return f"{country}|{alias}" if (country or alias) else "|"
