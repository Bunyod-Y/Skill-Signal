"""API budget and storage-policy enforcement.

Every check runs BEFORE an external request is made. Retries also consume
budget because the guard is consulted per attempt, and every attempt
(success or failure) is logged to query_manifests, from which usage is
derived.
"""
from datetime import datetime

from pyspark.sql import functions as F


class BudgetBlocked(Exception):
    """Source inactive or a request budget is exhausted."""


class StorageBlocked(Exception):
    """Source policy does not permit payload storage."""


class BudgetGuard:
    def __init__(self, spark, metadata_schema: str):
        self.spark = spark
        self.schema = metadata_schema
        self._budget_cache = None
        self._policy_cache = None

    def reload(self):
        """Drop cached config rows (after a policy/budget UPDATE)."""
        self._budget_cache = None
        self._policy_cache = None

    # ---- config rows ----
    def _budget_rows(self):
        if self._budget_cache is None:
            rows = self.spark.table(f"{self.schema}.api_request_budget").collect()
            self._budget_cache = {r["source"]: r.asDict() for r in rows}
        return self._budget_cache

    def _policy_rows(self):
        if self._policy_cache is None:
            rows = self.spark.table(f"{self.schema}.source_policies").collect()
            self._policy_cache = {r["source"]: r.asDict() for r in rows}
        return self._policy_cache

    # ---- storage policy ----
    def storage_allowed(self, source: str) -> bool:
        rows = self._policy_rows()
        if source not in rows:
            raise StorageBlocked(f"{source}: no row in source_policies")
        return bool(rows[source]["payload_storage_allowed"])

    def check_storage(self, source: str):
        """Fail fast before ANY fetch when payload storage is not permitted."""
        if not self.storage_allowed(source):
            raise StorageBlocked(f"{source}: payload storage not permitted by source_policies")

    # ---- request budget (daily / monthly / approved test calls) ----
    def _calls_since(self, source: str, since: datetime) -> int:
        df = self.spark.table(f"{self.schema}.query_manifests")
        return df.where((F.col("source") == source) & (F.col("called_at") >= F.lit(since))).count()

    def check_request(self, source: str, is_test_call: bool = False):
        """Raise BudgetBlocked unless one more request attempt is allowed."""
        rows = self._budget_rows()
        if source not in rows:
            raise BudgetBlocked(f"{source}: not configured in api_request_budget")
        b = rows[source]
        if not b["active"]:
            raise BudgetBlocked(f"{source}: ingestion disabled in api_request_budget")
        now = datetime.utcnow()
        day_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        daily_used = self._calls_since(source, day_start)
        if daily_used + 1 > b["daily_request_limit"]:
            raise BudgetBlocked(
                f"{source}: daily limit {b['daily_request_limit']} exceeded ({daily_used} used)")
        monthly_limit = b.get("monthly_request_limit")
        if monthly_limit is not None:
            month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            monthly_used = self._calls_since(source, month_start)
            if monthly_used + 1 > monthly_limit:
                raise BudgetBlocked(
                    f"{source}: monthly limit {monthly_limit} exceeded ({monthly_used} used)")
        if is_test_call:
            remaining = b.get("approved_test_calls_remaining")
            if remaining is None or remaining <= 0:
                raise BudgetBlocked(f"{source}: no approved test calls remaining")
        return True
