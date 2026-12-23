"""Data Coverage & Methodology page: what was observed, from where, when and
how — plus metric definitions, attribution and known limitations. Every
number on this page comes from the published Gold snapshot."""
import streamlit as st

import db
import queries
from formatting import (attribution_markdown, fmt_date, fmt_datetime,
                         fmt_int, fmt_pct)


def render(snapshot):
    sid = snapshot["snapshot_id"]

    st.markdown("## Data Coverage & Methodology")

    try:
        coverage = db.fetch_analytical(
            sid, *queries.market_overview_coverage(sid)
        )
        unknowns = db.fetch_analytical(sid, *queries.coverage_unknowns(sid))
    except db.AppDataUnavailable as exc:
        st.error(str(exc))
        return

    if coverage.empty:
        st.warning("No coverage data is available for this snapshot.")
        return

    total = int(coverage["postings_observed"].sum())
    countries = sorted(c for c in coverage["country_code"].dropna().tolist() if c)
    sources = sorted(s for s in coverage["source"].dropna().tolist() if s)

    k1, k2, k3 = st.columns(3)
    k1.metric("Observed postings in snapshot", fmt_int(total))
    k2.metric("Countries observed", fmt_int(len(countries)))
    k3.metric("Sources observed", fmt_int(len(sources)))

    st.markdown("### Current published snapshot")
    st.markdown(
        f"Snapshot ID **`{sid}`** · built {fmt_datetime(snapshot['built_at'])} · "
        f"published {fmt_datetime(snapshot['published_at'])} · "
        f"{fmt_int(snapshot['silver_rows'])} valid postings from Silver. The "
        "app pins this exact snapshot for every query on a page refresh, so "
        "all figures are consistent even while a new snapshot is being built."
    )

    st.markdown("### Sample and its limitations")
    st.warning(
        f"The current dataset is a **small sample: {fmt_int(total)} observed "
        f"{'UK' if countries == ['GB'] else ', '.join(countries)} job postings "
        f"from the {', '.join(sources)} source only, captured from a single "
        "API query page (the first 50 results of a 7-day GB \"data engineer\" "
        "search on 2026-12-22 — the ingestion checkpoint was intentionally not "
        "advanced because the scope was only partially fetched). "
        "It is NOT a market census: it does not cover all job boards, all "
        "roles or all countries, and partial ingestion means postings that "
        "match the search may be absent. Treat every figure as a sample "
        "observation, not a market-wide statistic."
    )

    st.markdown("### Observation and publication windows")
    st.markdown(
        f"Postings were published between **{fmt_date(coverage['first_posted_at'].dropna().min())}** "
        f"and **{fmt_date(coverage['last_posted_at'].dropna().max())}** "
        f"(per source `posted_at`); the snapshot was last ingested "
        f"{fmt_datetime(coverage['last_ingested_at'].dropna().max())} and last "
        f"observed {fmt_datetime(coverage['last_observed_at'].dropna().max())}."
    )

    st.markdown("### Source coverage")
    st.dataframe(
        coverage.rename(columns={
            "source": "Source",
            "country_code": "Country",
            "postings_observed": "Observed",
            "postings_new_in_snapshot": "New in snapshot",
            "distinct_companies": "Companies",
            "postings_with_skills": "With skills",
            "postings_without_skills": "Without skills",
            "postings_salary_disclosed": "Salary disclosed",
            "postings_salary_predicted": "Salary predicted",
            "postings_salary_unknown": "Salary unknown",
            "postings_salary_excluded_from_stats": "Excluded from stats",
        }),
        use_container_width=True,
        hide_index=True,
    )

    if not unknowns.empty:
        u = unknowns.iloc[0]
        st.markdown("### Known data-quality limitations (measured, not guessed)")
        st.markdown(
            f"* Seniority not determinable from title: **{fmt_int(u.seniority_unknown)}** "
            f"of {fmt_int(u.postings_total)} postings ({fmt_pct(u.seniority_unknown, u.postings_total)})\n"
            f"* Work mode not stated: **{fmt_int(u.work_mode_unknown)}** "
            f"({fmt_pct(u.work_mode_unknown, u.postings_total)})\n"
            f"* Employment type not stated: **{fmt_int(u.employment_unknown)}** "
            f"({fmt_pct(u.employment_unknown, u.postings_total)})\n"
            f"* City missing or too vague to normalize: **{fmt_int(u.city_missing)}** "
            f"({fmt_pct(u.city_missing, u.postings_total)})\n"
            f"* Postings where no dictionary skill matched: **{fmt_int(u.skills_empty)}** "
            f"({fmt_pct(u.skills_empty, u.postings_total)}) — driven mostly by "
            "truncated source descriptions\n"
            f"* Salary: all bounds currently carry ASSUMED currency and period "
            "flags, so benchmarks stay unavailable by design."
        )

    st.markdown("### Metric definitions")
    st.markdown(
        "* **Observed postings** — rows in the published Gold snapshot for the "
        "query scopes that ran; never \"active vacancies\".\n"
        "* **Distinct companies** — distinct normalized company names per "
        "source in the snapshot.\n"
        "* **Skill demand %** — distinct postings whose description matched the "
        "skill ÷ all observed postings in the snapshot (within a dimension "
        "value, ÷ that value's postings).\n"
        "* **Skill co-occurrence** — distinct postings mentioning both skills "
        "of a pair.\n"
        "* **Salary types** — *disclosed* (source states bounds), *predicted* "
        "(source estimates bounds), *not stated*.\n"
        "* **Salary benchmarks** — published ONLY for groups with verified "
        "currency AND period, disclosed bounds, outliers excluded.\n"
        "* **Data freshness** — last observation time across sources, plus "
        "posting-window bounds."
    )

    st.markdown("### Attribution")
    st.markdown(
        "\n".join(attribution_markdown(s) for s in sources)
        + "\n\nJob postings remain the property of their sources and the "
        "companies that posted them. This private, non-commercial research "
        "app links back to the original posting pages instead of reproducing "
        "full listing content."
    )
