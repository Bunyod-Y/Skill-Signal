# db.py — data access layer: Databricks-native auth, snapshot resolution,
# snapshot-aware caching.
#
# Contract (Phase 9 architecture):
# - The published snapshot is resolved ONCE per Streamlit run by
#   resolve_snapshot(); the exact snapshot_id is then passed into every
#   analytical query via fetch_analytical(). No query re-resolves the pointer.
# - Cache keys are (sql, sorted params) — they include the snapshot_id and
#   every filter parameter, so a new snapshot invalidates naturally and cache
#   can never mix data across snapshots.
# - All errors are sanitized: no hosts, tokens, or connection details ever
#   surface in the UI.
import pandas as pd
import streamlit as st

import config
import queries


class AppDataUnavailable(RuntimeError):
    """Sanitized, display-safe error for UI rendering."""


def _connection():
    """Open a warehouse connection with app service principal auth."""
    from databricks import sql
    from databricks.sdk.core import Config

    cfg = Config()  # Databricks Apps runtime injects credentials
    host = (cfg.host or "").replace("https://", "").replace("http://", "")
    if not host:
        raise AppDataUnavailable("Databricks host is not configured for this app.")
    if not config.WAREHOUSE_HTTP_PATH:
        raise AppDataUnavailable("SQL warehouse path is not configured for this app.")
    try:
        return sql.connect(
            server_hostname=host,
            http_path=config.WAREHOUSE_HTTP_PATH,
            credentials_provider=lambda: cfg.authenticate,
            _use_arrow_native_complex_types=False,
        )
    except AppDataUnavailable:
        raise
    except Exception as exc:  # sanitized: never leak host/credential details
        raise AppDataUnavailable(
            f"Could not open a warehouse connection ({type(exc).__name__})."
        ) from None


@st.cache_data(ttl=config.CACHE_TTL_SECONDS, show_spinner=False)
def _fetch(sql, params):
    """Execute one query; cache key = (sql, params) — snapshot-aware."""
    pdict = dict(params)
    try:
        with _connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, parameters=pdict)
                return cursor.fetchall_arrow().to_pandas()
    except AppDataUnavailable:
        raise
    except Exception as exc:  # sanitized for display
        raise AppDataUnavailable(f"Query failed ({type(exc).__name__}).") from None


def fetch(sql, params=None):
    """Run a query and return a pandas DataFrame (cached, snapshot-aware)."""
    items = tuple(sorted((params or {}).items()))
    return _fetch(sql, items)


def fetch_analytical(snapshot_id, sql, params=None):
    """Run an analytical query pinned to the resolved snapshot.

    Enforces the snapshot consistency contract: the snapshot_id resolved once
    per Streamlit run is bound into the query; callers cannot accidentally
    query a different snapshot through the UI path.
    """
    merged = {"snapshot_id": int(snapshot_id)}
    merged.update(params or {})
    return fetch(sql, merged)


def resolve_snapshot():
    """Resolve the published snapshot pointer (single source of truth).

    Called once per Streamlit run from the app entry point; the resulting
    snapshot_id is passed to every page. The pointer only ever references a
    validated, published snapshot (Phase 7/8 publication gate).
    """
    sql, params = queries.current_snapshot()
    df = fetch(sql, params)
    if df.empty:
        raise AppDataUnavailable("No published snapshot is currently available.")
    row = df.iloc[0]
    return {
        "snapshot_id": int(row["snapshot_id"]),
        "published_at": row["published_at"],
        "built_at": row["built_at"],
        "silver_rows": int(row["silver_rows"]),
    }
