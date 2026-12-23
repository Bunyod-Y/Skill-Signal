"""Phase 9 — application query and data-path validation against PROD Gold.

Read-only: every statement executed here is a SELECT; no Bronze, Silver,
Gold or metadata rows are ever modified. Zero external API calls. APP-F
exercises the app's real ``db.py`` path (databricks-sql-connector over the
SQL warehouse) exactly as the app runtime uses it; the other groups
validate through Spark against the same published snapshot.

Snapshot consistency: the pointer is resolved once (APP-E) and that exact
snapshot_id is bound into every analytical query; queries pinned to a
non-published snapshot id must return zero rows (APP-D).
"""
import json
import re
import sys

APP_DIR = "/Workspace/Users/bunyodyokubov3102@gmail.com/skill-signal/app"
if APP_DIR not in sys.path:
    sys.path.insert(0, APP_DIR)

import config
import queries

# Every analytical builder in queries.py, keyed by name, each returning
# (sql, params) for a given snapshot id. Used by the read-only sweep.
_ANALYTICAL = {
    "market_overview_coverage": lambda s: queries.market_overview_coverage(s),
    "market_publication_trend": lambda s: queries.market_publication_trend(s),
    "market_country_distribution": lambda s: queries.market_country_distribution(s),
    "market_role_distribution": lambda s: queries.market_role_distribution(s),
    "market_seniority_distribution": lambda s: queries.market_seniority_distribution(s),
    "market_work_mode_distribution": lambda s: queries.market_work_mode_distribution(s),
    "market_employment_distribution": lambda s: queries.market_employment_distribution(s),
    "market_source_distribution": lambda s: queries.market_source_distribution(s),
    "market_top_skills": lambda s: queries.market_top_skills(s),
    "explorer_skill_options": lambda s: queries.explorer_skill_options(s),
    "skill_ranking": lambda s: queries.skill_ranking(s),
    "skill_cooccurrence": lambda s: queries.skill_cooccurrence(s),
    "skills_by_dimension_country": lambda s: queries.skills_by_dimension(s, "country_code"),
    "skills_by_dimension_role": lambda s: queries.skills_by_dimension(s, "canonical_role"),
    "dimension_totals_country": lambda s: queries.dimension_totals(s, "country_code"),
    "dimension_totals_role": lambda s: queries.dimension_totals(s, "canonical_role"),
    "salary_type_counts": lambda s: queries.salary_type_counts(s),
    "salary_currency_period_groups": lambda s: queries.salary_currency_period_groups(s),
    "salary_verified_groups": lambda s: queries.salary_verified_groups(s),
    "salary_excluded_count": lambda s: queries.salary_excluded_count(s),
    "coverage_unknowns": lambda s: queries.coverage_unknowns(s),
}

_WRITE_TOKENS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP|TRUNCATE|OPTIMIZE|"
    r"VACUUM|GRANT|REVOKE|COPY|RESTORE|CALL)\b",
    re.IGNORECASE,
)


def _run(spark, pair):
    """Execute a (sql, params) builder result via Spark.

    Named parameters are interpolated literally (values in tests are
    internal constants); the app itself binds them properly through the
    connector (validated in APP-F).
    """
    sql, params = pair
    out = sql
    for key in sorted((params or {}).keys(), key=len, reverse=True):
        val = (params or {})[key]
        if val is None:
            lit = "NULL"
        elif isinstance(val, bool):
            lit = "true" if val else "false"
        elif isinstance(val, (int, float)):
            lit = str(val)
        else:
            lit = "'" + str(val).replace("'", "''") + "'"
        out = out.replace(":" + key, lit)
    return spark.sql(out)


def _pointer(spark):
    """The published snapshot pointer — resolved once, the app contract."""
    row = spark.sql(
        f"SELECT snapshot_id, silver_rows FROM {config.T_CURRENT_SNAPSHOT}"
    ).collect()
    assert len(row) == 1, f"pointer must have exactly 1 row, has {len(row)}"
    return int(row[0]["snapshot_id"]), int(row[0]["silver_rows"])


def _assert_read_only(name, sql):
    assert _WRITE_TOKENS.search(sql) is None, f"{name} contains a write token"
    assert sql.strip().upper().startswith("SELECT"), f"{name} is not a SELECT"


def test_a_query_integrity(spark):
    """APP-A: SELECT-only SQL, snapshot binding, whitelists, attribution."""
    sid, _ = _pointer(spark)

    for name, builder in _ANALYTICAL.items():
        sql, params = builder(sid)
        _assert_read_only(name, sql)
        assert ":snapshot_id" in sql, f"{name} is not snapshot-pinned"
        assert params.get("snapshot_id") == sid

    # pointer query itself is read-only
    sql, _ = queries.current_snapshot()
    _assert_read_only("current_snapshot", sql)

    # explorer builders: read-only + snapshot-pinned, including filters
    for col in queries._EXPLORER_FILTER_COLUMNS:
        sql, params = queries.explorer_filter_options(sid, col)
        _assert_read_only(f"explorer_filter_options[{col}]", sql)
        assert params["snapshot_id"] == sid
    for filters in (
        {},
        {"seniority": "lead", "skill": "sql"},
        {"search": "engineer", "date_from": "2026-12-01"},
        {"country": "gb", "city": "London", "salary_type": "disclosed"},
    ):
        sql, params = queries.explorer_count(sid, filters)
        _assert_read_only("explorer_count", sql)
        assert params["snapshot_id"] == sid
        sql, params = queries.explorer_page(sid, filters, limit=15, offset=15)
        _assert_read_only("explorer_page", sql)
        assert params["snapshot_id"] == sid

    # whitelists reject unknown names — injection surface is closed
    for bad in ("salary_min_raw; DROP TABLE x", "posting_key"):
        try:
            queries._distribution(bad)
            raise AssertionError("_distribution accepted unknown column")
        except ValueError:
            pass
        try:
            queries.explorer_filter_options(sid, bad)
            raise AssertionError("filter_options accepted unknown column")
        except ValueError:
            pass
        try:
            queries.skills_by_dimension(sid, bad)
            raise AssertionError("skills_by_dimension accepted unknown dimension")
        except ValueError:
            pass
        try:
            queries.dimension_totals(sid, bad)
            raise AssertionError("dimension_totals accepted unknown dimension")
        except ValueError:
            pass

    # attribution contract: label + URL present for every configured source
    for source, info in config.SOURCE_ATTRIBUTIONS.items():
        assert info["label"], f"{source} attribution label missing"
        assert info["url"].startswith("https://"), f"{source} attribution url missing"
    # every app table lives in the read-only gold schema
    for table in (config.T_JOB_EXPLORER, config.T_ROLE_DAILY, config.T_SKILL_DAILY,
                  config.T_SOURCE_COVERAGE, config.T_CURRENT_SNAPSHOT):
        assert table.startswith("skillsignal.gold."), f"{table} outside gold schema"


def test_b_metric_accuracy(spark):
    """APP-B: app queries reconcile exactly with published Gold facts."""
    sid, silver_rows = _pointer(spark)

    # registry cross-check: snapshot published, explorer row count matches
    reg = spark.sql(
        "SELECT status, CAST(row_counts AS STRING) AS row_counts_json FROM "
        "skillsignal.metadata.snapshot_registry "
        f"WHERE snapshot_id = {sid}"
    ).collect()
    assert len(reg) == 1 and reg[0]["status"] == "published", "pointer snapshot not published"
    row_counts = json.loads(reg[0]["row_counts_json"])
    explorer_expected = int(row_counts.get("job_explorer", -1))

    coverage = _run(spark, queries.market_overview_coverage(sid)).collect()
    assert len(coverage) == 1, f"expected 1 coverage row, got {len(coverage)}"
    c = coverage[0].asDict()
    total = int(c["postings_observed"])
    assert total == explorer_expected == silver_rows == 50, (
        f"postings mismatch: coverage={total} explorer={explorer_expected} "
        f"pointer_silver={silver_rows}"
    )
    assert int(c["distinct_companies"]) == 40
    assert int(c["postings_with_skills"]) == 24
    assert int(c["postings_salary_disclosed"]) == 26
    assert int(c["postings_salary_predicted"]) == 24
    assert int(c["postings_salary_unknown"]) == 0

    # distributions all sum to the same total
    for name in ("market_country_distribution", "market_role_distribution",
                 "market_seniority_distribution", "market_work_mode_distribution",
                 "market_employment_distribution", "market_source_distribution"):
        got = int(_run(spark, _ANALYTICAL[name](sid)).groupBy().sum("postings").collect()[0][0])
        assert got == total, f"{name} sums to {got}, expected {total}"

    # known distribution facts
    def _dist_value(name, value):
        rows = _run(spark, _ANALYTICAL[name](sid)).collect()
        for r in rows:
            if str(r["value"]) == value:
                return int(r["postings"])
        return 0
    assert _dist_value("market_seniority_distribution", "lead") == 2
    assert _dist_value("market_work_mode_distribution", "remote") == 7
    assert _dist_value("market_country_distribution", "GB") == 50
    assert _dist_value("market_source_distribution", "adzuna") == 50

    # skill ranking: exact top skills from the published snapshot
    ranking = {
        r["skill_key"]: int(r["postings_with_skill"])
        for r in _run(spark, queries.skill_ranking(sid)).collect()
    }
    assert ranking.get("sql") == 10 and ranking.get("python") == 9
    assert ranking.get("azure") == 7 and ranking.get("databricks") == 5
    assert ranking.get("kubernetes") == 1
    assert len(ranking) == 9

    # top skills (limited) is a prefix of the full ranking ordering
    top = {
        r["skill_key"]: int(r["postings_with_skill"])
        for r in _run(spark, queries.market_top_skills(sid, limit=3)).collect()
    }
    assert list(top) == ["sql", "python", "azure"], f"top-3 order wrong: {list(top)}"

    # salary typing, exclusions, unavailable benchmarks
    types = {
        str(r["salary_type"]): int(r["postings"])
        for r in _run(spark, queries.salary_type_counts(sid)).collect()
    }
    assert types == {"disclosed": 26, "predicted": 24}, f"salary typing wrong: {types}"
    excluded = _run(spark, queries.salary_excluded_count(sid)).collect()
    assert int(excluded[0]["excluded"]) == 1
    verified = _run(spark, queries.salary_verified_groups(sid)).collect()
    assert len(verified) == 0, "verified benchmark groups must be empty (all assumed)"

    # coverage unknowns match the Silver-derived facts published in Gold
    u = _run(spark, queries.coverage_unknowns(sid)).collect()[0].asDict()
    assert int(u["postings_total"]) == 50
    assert int(u["seniority_unknown"]) == 48
    assert int(u["work_mode_unknown"]) == 27
    assert int(u["employment_unknown"]) == 19
    assert int(u["city_missing"]) == 12
    assert int(u["skills_empty"]) == 26
    assert int(u["location_vague"]) == 12


def _count(spark, sid, filters):
    row = _run(spark, queries.explorer_count(sid, filters)).collect()[0]
    return int(row["matching"])


def test_c_explorer_filters_pagination(spark):
    """APP-C: filters, search, date bounds, deterministic pagination."""
    sid, _ = _pointer(spark)

    assert _count(spark, sid, {}) == 50, "unfiltered count must be the snapshot total"

    # exact known filter outcomes
    assert _count(spark, sid, {"seniority": "lead"}) == 2
    assert _count(spark, sid, {"work_mode": "remote"}) == 7
    assert _count(spark, sid, {"skill": "sql"}) == 10
    assert _count(spark, sid, {"salary_type": "disclosed"}) == 26
    assert _count(spark, sid, {"source": "remotive"}) == 0
    assert _count(spark, sid, {"source": "adzuna"}) == 50
    assert _count(spark, sid, {"country": "GB", "role": "data_engineer"}) == 50

    # search over title + company (LIKE, case-insensitive)
    n_search = _count(spark, sid, {"search": "engineer"})
    assert n_search > 0, "search 'engineer' must match titles"
    assert _count(spark, sid, {"search": "zzzz-no-such-company"}) == 0

    # date bounds: trend facts say 2 postings on 2026-12-22, 3 on 2026-12-21
    assert _count(spark, sid, {"date_from": "2026-12-22"}) == 2
    assert _count(spark, sid, {"date_to": "2026-12-20"}) == 50 - 2 - 3

    # pagination: disjoint consecutive pages, stable ordering, full coverage
    pages = [
        _run(spark, queries.explorer_page(sid, {}, limit=15, offset=off)).collect()
        for off in (0, 15, 30, 45)
    ]
    keys = [[r["posting_key"] for r in p] for p in pages]
    assert [len(p) for p in pages] == [15, 15, 15, 5]
    assert len(set().union(*[set(k) for k in keys])) == 50, "pages must cover all 50 rows"
    assert sum(len(k) for k in keys) == 50, "pages must not overlap"
    # every page result carries the link + salary/skill payload columns
    for r in pages[0]:
        assert r["posting_url"], "missing original posting link"

    # filter options come from the snapshot only (whitelisted columns)
    opts = {
        col: [str(r["value"]) for r in _run(spark, queries.explorer_filter_options(sid, col)).collect()]
        for col in ("country", "seniority", "work_mode", "salary_type", "source")
    }
    assert opts["country"] == ["GB"]
    assert "lead" in opts["seniority"]
    assert set(opts["source"]) == {"adzuna"}


def test_d_empty_and_unpublished(spark):
    """APP-D: empty results and non-published snapshots never yield data."""
    sid, _ = _pointer(spark)

    # filters that match nothing: count 0, page empty
    assert _count(spark, sid, {"city": "No Such City"}) == 0
    page = _run(spark, queries.explorer_page(sid, {"city": "No Such City"}, 15, 0)).collect()
    assert page == []

    # a snapshot id that was never published returns zero rows everywhere:
    # the app can therefore never display unpublished data
    ghost = 0
    for name, builder in _ANALYTICAL.items():
        rows = _run(spark, builder(ghost)).collect()
        assert rows == [] or all(
            (int(getattr(r, "postings", 0) or 0) == 0 for r in rows)
        ), f"ghost snapshot produced data via {name}"
    sql, params = queries.explorer_count(ghost, {})
    assert int(_run(spark, (sql, params)).collect()[0]["matching"]) == 0

    # option builders against the ghost snapshot are empty too
    for col in queries._EXPLORER_FILTER_COLUMNS:
        rows = _run(spark, queries.explorer_filter_options(ghost, col)).collect()
        assert rows == [], f"ghost snapshot options non-empty for {col}"


def test_e_snapshot_consistency(spark):
    """APP-E: pointer resolved once; every query pinned to the same id."""
    sid, silver_rows = _pointer(spark)

    # the pointer references a published registry row with matching silver_rows
    reg = spark.sql(
        "SELECT status, CAST(checks AS STRING) AS checks FROM "
        "skillsignal.metadata.snapshot_registry "
        f"WHERE snapshot_id = {sid}"
    ).collect()
    assert len(reg) == 1 and reg[0]["status"] == "published"
    assert "silver_non_empty" in reg[0]["checks"]

    # current_snapshot builder (the app's resolution query) agrees with the
    # direct pointer read and reports the same silver row count
    ptr = _run(spark, queries.current_snapshot()).collect()
    assert len(ptr) == 1
    assert int(ptr[0]["snapshot_id"]) == sid
    assert int(ptr[0]["silver_rows"]) == silver_rows == 50

    # totals agree across independent snapshot-pinned queries
    trend = int(
        _run(spark, queries.market_publication_trend(sid))
        .groupBy().sum("postings").collect()[0][0]
    )
    countries = int(
        _run(spark, queries.market_country_distribution(sid))
        .groupBy().sum("postings").collect()[0][0]
    )
    assert trend == countries == silver_rows, "snapshot totals disagree"


def test_f_real_app_data_path(spark):
    """APP-F: db.py over the real SQL warehouse — parameter binding,
    snapshot resolution, credential-safe errors. Read-only SELECTs only."""
    import db  # imports streamlit + connector; runs in bare cache mode

    sid_direct, silver_rows = _pointer(spark)

    snap = db.resolve_snapshot()
    assert int(snap["snapshot_id"]) == sid_direct, (
        f"db.resolve_snapshot returned {snap['snapshot_id']}, pointer is {sid_direct}"
    )
    assert int(snap["silver_rows"]) == silver_rows

    # unfiltered explorer count through the real connector (named params)
    sql, params = queries.explorer_count(sid_direct, {})
    df = db.fetch_analytical(sid_direct, sql, params)
    assert int(df["matching"].iloc[0]) == 50

    # a real filter binds correctly through the connector
    sql, params = queries.explorer_count(sid_direct, {"seniority": "lead"})
    df = db.fetch_analytical(sid_direct, sql, params)
    assert int(df["matching"].iloc[0]) == 2

    # pagination through the connector returns rows with links
    sql, params = queries.explorer_page(sid_direct, {}, 15, 0)
    df = db.fetch_analytical(sid_direct, sql, params)
    assert len(df) == 15
    assert df["posting_url"].notna().all()

    # salary typing through the connector
    sql, params = queries.salary_type_counts(sid_direct)
    df = db.fetch_analytical(sid_direct, sql, params)
    got = {str(r.salary_type): int(r.postings) for r in df.itertuples()}
    assert got == {"disclosed": 26, "predicted": 24}

    # credential-safe error: a failing query raises AppDataUnavailable whose
    # message leaks neither host nor warehouse path nor any credential
    try:
        db.fetch("SELECT * FROM skillsignal.gold.definitely_missing_table", {})
        raise AssertionError("expected AppDataUnavailable")
    except db.AppDataUnavailable as exc:
        msg = str(exc)
        assert "http" not in msg.lower() and "sql/1.0" not in msg
        assert "token" not in msg.lower() and "password" not in msg.lower()

    # cached repeat returns the same result (snapshot-aware cache key)
    sql, params = queries.explorer_count(sid_direct, {"seniority": "lead"})
    df2 = db.fetch_analytical(sid_direct, sql, params)
    assert int(df2["matching"].iloc[0]) == 2


GROUPS = [
    ("APP-A query integrity & read-only", test_a_query_integrity),
    ("APP-B metric accuracy vs Gold", test_b_metric_accuracy),
    ("APP-C explorer filters & pagination", test_c_explorer_filters_pagination),
    ("APP-D empty results & unpublished snapshots", test_d_empty_and_unpublished),
    ("APP-E snapshot consistency", test_e_snapshot_consistency),
    ("APP-F real app data path (db.py + connector)", test_f_real_app_data_path),
]


def run_all(spark):
    """Run every group; print PASS/FAIL per group; return the report."""
    report = {}
    for name, fn in GROUPS:
        try:
            fn(spark)
            report[name] = "PASS"
            print(f"[PASS] {name}")
        except Exception as exc:  # noqa: BLE001
            report[name] = f"FAIL: {type(exc).__name__}: {exc}"
            print(f"[FAIL] {name}: {type(exc).__name__}: {exc}")
    return report
