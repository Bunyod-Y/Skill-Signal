"""Source adapters: request building, pagination, retries, throttling.

Credential safety: credentials are supplied by a LAZY provider and are ONLY
used inside the real HTTP request of AdzunaAdapter. They never appear in
request_context, manifests, logs, or exceptions. Dry-run tests use
MockAdapter, which performs no network I/O and never touches credentials.
"""
import time
from abc import ABC, abstractmethod

import requests

from .budget import BudgetBlocked


class SourceRequestError(Exception):
    """A request failed after retries, or failed non-retryably."""


def adzuna_credentials_provider(dbutils):
    """Lazy credential provider backed by the Databricks secret scope
    'skillsignal'. Only real authenticated runs invoke it; never dry-run."""
    def provider():
        return (
            dbutils.secrets.get(scope="skillsignal", key="adzuna_app_id"),
            dbutils.secrets.get(scope="skillsignal", key="adzuna_app_key"),
        )
    return provider


class BaseAdapter(ABC):
    def __init__(self, settings, budget_guard, manifest_logger,
                 is_test_call=False, min_request_interval_s=None):
        self.settings = settings
        self.guard = budget_guard
        self.manifest = manifest_logger
        self.is_test_call = is_test_call
        self.min_interval = (settings.min_request_interval_s
                             if min_request_interval_s is None
                             else min_request_interval_s)
        self._last_request_ts = 0.0
        self.manifest_errors = []  # non-fatal bookkeeping outages, surfaced to the run record

    @abstractmethod
    def scopes(self):
        """Iterable of scope dicts, e.g. {'country': 'gb', 'role_alias': 'data engineer'}."""

    @abstractmethod
    def _request(self, scope, page):
        """Perform ONE request attempt. Returns (http_status, parsed_body)."""

    @abstractmethod
    def _extract_records(self, body):
        """List of raw job records from a successful body."""

    def request_context(self, scope, page):
        """Credential-free context recorded with every page and envelope row."""
        return {
            "endpoint": self.settings.base_url,
            "country": scope.get("country"),
            "role_alias": scope.get("role_alias"),
            "page": page,
            "results_per_page": self.settings.results_per_page,
            "max_days_old": self.settings.max_days_old,
        }

    def fetch_scope(self, scope):
        """Yield (page, records) per successfully fetched page, with retries."""
        page = 1
        while True:
            records = self._fetch_page_with_retry(scope, page)
            yield page, records
            page_complete = (len(records) < self.settings.results_per_page
                             or not self.settings.paginate
                             or page >= self.settings.max_pages)
            if page_complete:
                return
            page += 1

    def _throttle(self):
        if self.min_interval and self._last_request_ts:
            wait = self.min_interval - (time.time() - self._last_request_ts)
            if wait > 0:
                time.sleep(wait)
        self._last_request_ts = time.time()

    def _fetch_page_with_retry(self, scope, page):
        last_error = None
        attempt = 0
        while attempt <= self.settings.max_retries:
            attempt += 1
            # Budget check BEFORE every attempt; retries consume budget.
            self.guard.check_request(self.settings.name, is_test_call=self.is_test_call)
            self._throttle()
            t0 = time.time()
            try:
                status, body = self._request(scope, page)
            except BudgetBlocked:
                raise
            except Exception as exc:  # timeout / connection error
                status, body = 599, {"error": f"{type(exc).__name__}: {str(exc)[:100]}"}
            duration_ms = int((time.time() - t0) * 1000)
            records = self._extract_records(body) if status == 200 else []
            try:
                self._log_attempt(scope, page, attempt, status, len(records), duration_ms)
            except Exception as log_exc:
                # A bookkeeping failure must NEVER discard a successfully
                # received payload: record the outage and keep the records.
                self.manifest_errors.append(
                    f"page {page} attempt {attempt} not logged to query_manifests: "
                    f"{type(log_exc).__name__}: {str(log_exc)[:200]}")
            if status == 200:
                return records
            if status == 429 or status >= 500:
                last_error = f"HTTP {status}"
                time.sleep(self.settings.backoff_base_s * (2 ** (attempt - 1)))
                continue
            raise SourceRequestError(f"HTTP {status}: non-retryable")
        raise SourceRequestError(
            f"retries exhausted after {attempt - 1} attempts ({last_error})")

    def _log_attempt(self, scope, page, attempt, status, records, duration_ms):
        ctx = self.request_context(scope, page)
        ctx["attempt"] = attempt
        ctx["http_status"] = status
        self.manifest.log_query(
            source=self.settings.name,
            endpoint=ctx["endpoint"],
            request_context=ctx,
            http_status=status,
            records_returned=records,
            attempt=attempt,
            duration_ms=duration_ms,
        )


class AdzunaAdapter(BaseAdapter):
    """Adzuna jobs search API. Page-based pagination per (country, role alias)
    scope; incremental window via max_days_old. Auth via app_id/app_key query
    params supplied by the lazy credentials provider (never logged)."""

    def __init__(self, settings, budget_guard, manifest_logger, role_aliases,
                 credentials_provider, **kwargs):
        super().__init__(settings, budget_guard, manifest_logger, **kwargs)
        self.role_aliases = list(role_aliases)
        self._credentials_provider = credentials_provider  # lazy; not called in dry-run
        self.last_count = None  # total result count reported by the source (from response body)
        self.last_headers = None  # response headers of the last request (quota evidence)

    def scopes(self):
        for country in self.settings.countries:
            for alias in self.role_aliases:
                yield {"country": country, "role_alias": alias}

    def request_context(self, scope, page):
        ctx = super().request_context(scope, page)
        ctx["endpoint"] = f"{self.settings.base_url}/{{country}}/search/{{page}}"
        return ctx

    def _request(self, scope, page):
        app_id, app_key = self._credentials_provider()  # only here; never logged
        params = {
            "app_id": app_id,
            "app_key": app_key,
            "what": scope["role_alias"],
            "results_per_page": self.settings.results_per_page,
        }
        if self.settings.max_days_old:
            params["max_days_old"] = self.settings.max_days_old
        resp = requests.get(
            f"{self.settings.base_url}/{scope['country']}/search/{page}",
            params=params,
            timeout=self.settings.timeout_s,
            allow_redirects=False,  # never follow redirects: could carry credential query params to another host
        )
        self.last_headers = dict(resp.headers)
        try:
            body = resp.json()
        except ValueError:
            body = {"error": resp.text[:100]}
        return resp.status_code, body

    def _extract_records(self, body):
        if isinstance(body, dict):
            self.last_count = body.get("count")  # total results reported by Adzuna
            return body.get("results", [])
        return []


class RemotiveAdapter(BaseAdapter):
    """Remotive public remote-jobs feed: a single call; relevance filtering
    happens in memory in the runner (no source-side filtering available)."""

    def scopes(self):
        yield {"country": None, "role_alias": None}

    def _request(self, scope, page):
        resp = requests.get(
            self.settings.base_url,
            params={"limit": self.settings.results_per_page},
            timeout=self.settings.timeout_s,
            allow_redirects=False,  # never follow redirects
        )
        try:
            body = resp.json()
        except ValueError:
            body = {"error": resp.text[:100]}
        return resp.status_code, body

    def _extract_records(self, body):
        return body.get("jobs", []) if isinstance(body, dict) else []


class MockAdapter(BaseAdapter):
    """Offline adapter for dry-run tests: no network, no credentials.

    pages_by_scope: {"country|role_alias": [{"status": 200, "body": {...}}, ...]}
    consumed per page index. A {"status": N} entry without a body simulates a
    failed attempt; the next entry serves the retry. Use the key "|" for a
    single global scope (Remotive-style).
    """

    def __init__(self, settings, budget_guard, manifest_logger, pages_by_scope, **kwargs):
        kwargs.setdefault("min_request_interval_s", 0)
        super().__init__(settings, budget_guard, manifest_logger, **kwargs)
        self.pages_by_scope = {k: list(v) for k, v in pages_by_scope.items()}
        self._cursor = {}
        self.call_count = 0

    def scopes(self):
        for key in self.pages_by_scope:
            if "|" in key:
                country, alias = key.split("|", 1)
            else:
                country, alias = None, None
            yield {"country": country, "role_alias": alias}

    def _request(self, scope, page):
        self.call_count += 1
        key = self._scope_key(scope)
        idx = self._cursor.get((key, page), 0)
        scripted = self.pages_by_scope[key][idx]
        self._cursor[(key, page)] = idx + 1
        return scripted.get("status", 200), scripted.get("body", {"error": "mock failure"})

    def _extract_records(self, body):
        return body.get("results", []) if isinstance(body, dict) else []

    def request_context(self, scope, page):
        ctx = super().request_context(scope, page)
        ctx["mock"] = True
        return ctx

    @staticmethod
    def _scope_key(scope):
        return f"{scope.get('country') or ''}|{scope.get('role_alias') or ''}"
