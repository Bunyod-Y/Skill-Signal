"""Market Overview page: KPI cards, publication trend, distributions,
freshness and skill extraction coverage. All figures come from the published
Gold snapshot (source_coverage_snap / job_explorer_snap / skill_daily_metrics_snap).
"""
import streamlit as st

import config
import db
import queries
from formatting import fmt_date, fmt_datetime, fmt_int, fmt_pct, humanize_label


def _bar(df, label, color_index=0, horizontal=False):
    """Render a (value, postings) distribution as a labeled bar chart."""
    if df is None or df.empty:
        st.caption(f"_{label}: no data._")
        return
    chart_df = df.copy()
    chart_df["value"] = chart_df["value"].map(humanize_label)
    chart_df = chart_df.set_index("value")[["postings"]]
    st.markdown(f"**{label}**")
    st.bar_chart(
        chart_df,
        color=config.CHART_PALETTE[color_index % len(config.CHART_PALETTE)],
        horizontal=horizontal,
    )


def render(snapshot):
    sid = snapshot["snapshot_id"]

    try:
        coverage = db.fetch_analytical(
            sid, *queries.market_overview_coverage(sid)
        )
    except db.AppDataUnavailable as exc:
        st.error(str(exc))
        return

    if coverage.empty:
        st.warning(
            "No source coverage data is available for the current snapshot."
        )
        return

    total = int(coverage["postings_observed"].sum())
    with_skills = int(coverage["postings_with_skills"].sum())
    companies = int(coverage["distinct_companies"].sum())
    first_posted = coverage["first_posted_at"].dropna().min()
    last_posted = coverage["last_posted_at"].dropna().max()
    last_observed = coverage["last_observed_at"].dropna().max()
    last_ingested = coverage["last_ingested_at"].dropna().max()

    st.info(
        "Figures below describe **observed job postings** captured from "
        "permitted sources — they are *not* confirmed active vacancies, and "
        "they are not the entire labor market. A posting not re-observed is "
        "not evidence that the vacancy closed."
    )

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Observed postings", fmt_int(total), help="Total postings in the published snapshot.")
    k2.metric("Distinct companies", fmt_int(companies), help="Per observed source; may overlap if several sources cover the same market.")
    k3.metric(
        "Skill extraction coverage",
        fmt_pct(with_skills, total),
        help="Postings where at least one dictionary skill was extracted from the source description.",
    )
    k4.metric("Posting window", f"{fmt_date(first_posted)} – {fmt_date(last_posted)}", help="Earliest to latest posted_at in the snapshot.")
    k5.metric("Data freshness", fmt_datetime(last_observed), help="Most recent observation time across sources.")

    st.caption(
        f"Last ingestion run: {fmt_datetime(last_ingested)} · "
        f"Postings new in this snapshot: {fmt_int(coverage['postings_new_in_snapshot'].sum())}"
    )

    try:
        trend = db.fetch_analytical(
            sid, *queries.market_publication_trend(sid)
        )
        countries = db.fetch_analytical(
            sid, *queries.market_country_distribution(sid)
        )
        roles = db.fetch_analytical(
            sid, *queries.market_role_distribution(sid)
        )
        seniority = db.fetch_analytical(
            sid, *queries.market_seniority_distribution(sid)
        )
        work_mode = db.fetch_analytical(
            sid, *queries.market_work_mode_distribution(sid)
        )
        employment = db.fetch_analytical(
            sid, *queries.market_employment_distribution(sid)
        )
        top_skills = db.fetch_analytical(
            sid, *queries.market_top_skills(sid)
        )
    except db.AppDataUnavailable as exc:
        st.error(str(exc))
        return

    st.markdown("## Publication trend")
    if trend.empty:
        st.caption("_No publication dates available._")
    else:
        trend_df = trend.copy().set_index("posted_date")[["postings"]]
        st.bar_chart(trend_df, color=config.CHART_PALETTE[0])
        st.caption("Observed postings by publication date (posted_at, snapshot-wide).")

    c_left, c_right = st.columns(2)
    with c_left:
        _bar(countries, "Observed postings by country", 0)
        _bar(seniority, "Seniority", 2)
        _bar(employment, "Employment type", 4)
    with c_right:
        _bar(roles, "Observed postings by role", 1, horizontal=True)
        _bar(work_mode, "Work mode", 3)

    st.markdown("## Top technology skills")
    if top_skills.empty:
        st.caption("_No skills were extracted in this snapshot._")
    else:
        skills_df = top_skills.copy().set_index("skill_key")[["postings_with_skill"]]
        skills_df["share"] = (
            100.0 * skills_df["postings_with_skill"] / total
        ).round(1)
        st.bar_chart(skills_df[["postings_with_skill"]], color=config.CHART_PALETTE[5], horizontal=True)
        st.caption(
            f"Distinct postings per skill; share of {fmt_int(total)} observed postings "
            "in parentheses. Skill extraction runs on source descriptions that may be "
            "truncated — missing matches are not evidence that a skill is not required."
        )
        st.dataframe(
            skills_df.rename(columns={"postings_with_skill": "Postings", "share": "% of snapshot"}),
            use_container_width=True,
        )

    st.markdown("## Data freshness")
    st.dataframe(
        coverage.rename(columns={
            "source": "Source",
            "country_code": "Country",
            "postings_observed": "Observed",
            "distinct_companies": "Companies",
            "first_posted_at": "First posted",
            "last_posted_at": "Last posted",
            "last_ingested_at": "Last ingested",
            "last_observed_at": "Last observed",
        }),
        use_container_width=True,
        hide_index=True,
    )
