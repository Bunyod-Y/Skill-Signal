"""Run bookkeeping: ingestion_runs, query_manifests, checkpoints, posting
observations. All writes go to the configured metadata schema (production or
the isolated test schema). start_run is idempotent on run_id so retried
logical runs never duplicate the run row.
"""
import json
from datetime import datetime

from pyspark.sql import functions as F


def _lit(value) -> str:
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


class Monitoring:
    def __init__(self, spark, metadata_schema, source, run_id, scheduled_at=None):
        self.spark = spark
        self.schema = metadata_schema
        self.source = source
        self.run_id = run_id
        self.scheduled_at = scheduled_at or datetime.utcnow()
        self.started_at = datetime.utcnow()

    def start_run(self):
        sched = self.scheduled_at.isoformat(sep=" ")
        started = self.started_at.isoformat(sep=" ")
        self.spark.sql(f"""
            MERGE INTO {self.schema}.ingestion_runs t
            USING (SELECT {_lit(self.run_id)} AS run_id,
                          CAST('{sched}' AS TIMESTAMP) AS scheduled_at,
                          CAST('{started}' AS TIMESTAMP) AS started_at) s
            ON t.run_id = s.run_id
            WHEN NOT MATCHED THEN INSERT (run_id, scheduled_at, started_at, status)
            VALUES (s.run_id, s.scheduled_at, s.started_at, 'running')
        """)

    def finish_run(self, status, counters, error_summary=None):
        calls = (self.spark.table(f"{self.schema}.query_manifests")
                 .where(F.col("run_id") == self.run_id).count())
        now = datetime.utcnow().isoformat(sep=" ")
        self.spark.sql(f"""
            MERGE INTO {self.schema}.ingestion_runs t
            USING (SELECT
                     {_lit(self.run_id)} AS run_id,
                     CAST('{now}' AS TIMESTAMP) AS finished_at,
                     {_lit(status)} AS status,
                     {int(counters.get('fetched', 0))} AS records_fetched,
                     {int(counters.get('new', 0))} AS records_new,
                     {int(counters.get('changed', 0))} AS records_changed,
                     {int(counters.get('filtered', 0))} AS records_filtered,
                     {int(counters.get('unchanged', 0))} AS records_unchanged,
                     {int(counters.get('failed', 0))} AS records_failed,
                     {int(counters.get('retry_skipped', 0))} AS records_retry_skipped,
                     {int(calls)} AS api_calls_used,
                     {_lit(error_summary)} AS error_summary) s
            ON t.run_id = s.run_id
            WHEN MATCHED THEN UPDATE SET
              t.finished_at = s.finished_at, t.status = s.status,
              t.records_fetched = s.records_fetched, t.records_new = s.records_new,
              t.records_changed = s.records_changed, t.records_filtered = s.records_filtered,
              t.records_unchanged = s.records_unchanged, t.records_failed = s.records_failed,
              t.records_retry_skipped = s.records_retry_skipped,
              t.api_calls_used = s.api_calls_used, t.error_summary = s.error_summary
        """)

    def log_query(self, source, endpoint, request_context, http_status,
                  records_returned, attempt, duration_ms):
        # NOTE: column name is `request_params` per the Phase 4 production
        # query_manifests contract (docs/data-contracts.md); do NOT rename it.
        row = [(self.run_id, source, endpoint, json.dumps(request_context, sort_keys=True),
                int(http_status), int(records_returned), int(attempt), int(duration_ms),
                datetime.utcnow())]
        schema = ("run_id STRING, source STRING, endpoint STRING, request_params STRING, "
                  "http_status INT, records_returned INT, attempt INT, "
                  "duration_ms INT, called_at TIMESTAMP")
        df = self.spark.createDataFrame(row, schema)
        df = df.withColumn("request_params", F.parse_json("request_params"))
        df.write.mode("append").saveAsTable(f"{self.schema}.query_manifests")

    def record_observations(self, posting_keys):
        rows = [(self.run_id, self.source, k, datetime.utcnow())
                for k in sorted(posting_keys)]
        df = self.spark.createDataFrame(
            rows, "run_id STRING, source STRING, posting_key STRING, observed_at TIMESTAMP")
        df.write.mode("append").saveAsTable(f"{self.schema}.posting_observations")

    def advance_checkpoint(self, scope, window_params):
        """Called by the runner ONLY after a scope completed fully."""
        country, alias = scope.get("country"), scope.get("role_alias")
        scope_key = f"{country}|{alias}" if (country or alias) else "|"
        params = json.dumps(window_params, sort_keys=True).replace("'", "''")
        ts = datetime.utcnow().isoformat(sep=" ")
        self.spark.sql(f"""
            MERGE INTO {self.schema}.checkpoints t
            USING (SELECT {_lit(self.source)} AS source,
                          {_lit(scope_key)} AS scope,
                          CAST('{ts}' AS TIMESTAMP) AS last_success_at,
                          parse_json('{params}') AS window_params) s
            ON t.source = s.source AND t.scope = s.scope
            WHEN MATCHED THEN UPDATE SET
              t.last_success_at = s.last_success_at, t.window_params = s.window_params
            WHEN NOT MATCHED THEN INSERT (source, scope, last_success_at, window_params)
            VALUES (s.source, s.scope, s.last_success_at, s.window_params)
        """)
