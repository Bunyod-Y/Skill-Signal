"""Skill Intelligence page: demand rankings, demand percentages,
co-occurrence, extraction coverage and dimension comparisons."""
import streamlit as st

import config
import db
import queries
from formatting import fmt_int, fmt_pct, humanize_label


def render(snapshot):
    sid = snapshot["snapshot_id"]
    total = int(snapshot["silver_rows"])

    st.markdown("## Skill Intelligence")

    try:
        coverage = db.fetch_analytical(
            sid, *queries.market_overview_coverage(sid)
        )
        ranking = db.fetch_analytical(sid, *queries.skill_ranking(sid))
        cooccurrence = db.fetch_analytical(
            sid, *queries.skill_cooccurrence(sid)
        )
    except db.AppDataUnavailable as exc:
        st.error(str(exc))
        return

    with_skills = int(coverage["postings_with_skills"].sum()) if not coverage.empty else 0

    st.warning(
        "**Limitation.** Skills are extracted from source-provided job "
        "descriptions that may be truncated, so required skills can be missing "
        "from the visible text. A skill *not* shown for a posting is **not** "
        "evidence that the skill is not required, and low demand for a skill "
        "is not evidence that the skill is unimportant in the market."
    )

    k1, k2, k3 = st.columns(3)
    k1.metric("Skills detected", fmt_int(len(ranking)))
    k2.metric(
        "Postings with ≥ 1 skill", fmt_int(with_skills),
        help="Postings where the dictionary matched at least one skill.",
    )
    k3.metric(
        "Skill extraction coverage", fmt_pct(with_skills, total),
        help="Share of snapshot postings with at least one extracted skill.",
    )

    st.markdown("### Skill demand ranking")
    if ranking.empty:
        st.info("No skills were detected in this snapshot.")
    else:
        rank_df = ranking.copy()
        rank_df["demand_pct"] = (100.0 * rank_df["postings_with_skill"] / total).round(1)
        rank_df = rank_df.rename(columns={
            "skill_key": "Skill",
            "postings_with_skill": "Distinct postings",
            "demand_pct": "Demand %",
        })
        left, right = st.columns([3, 2])
        with left:
            st.dataframe(rank_df, use_container_width=True, hide_index=True)
        with right:
            chart = ranking.copy().set_index("skill_key")[["postings_with_skill"]]
            st.bar_chart(chart, color=config.CHART_PALETTE[0], horizontal=True)
            st.caption(
                f"Demand % = distinct postings mentioning the skill ÷ "
                f"{fmt_int(total)} observed postings in the snapshot."
            )

    st.markdown("### Skill co-occurrence")
    if cooccurrence.empty:
        st.info(
            "No skill pairs co-occur in this snapshot (fewer than two postings "
            "share a skill pair)."
        )
    else:
        co_df = cooccurrence.rename(columns={
            "skill_1": "Skill A",
            "skill_2": "Skill B",
            "postings_together": "Postings mentioning both",
        })
        st.dataframe(co_df, use_container_width=True, hide_index=True)
        st.caption(
            "Pairs computed within individual postings (a posting mentioning "
            "both skills counts once per pair)."
        )

    st.markdown("### Comparisons by country and role")
    for dimension, label in (("country_code", "Country"), ("canonical_role", "Role")):
        try:
            totals = db.fetch_analytical(
                sid, *queries.dimension_totals(sid, dimension)
            )
            by_dim = db.fetch_analytical(
                sid, *queries.skills_by_dimension(sid, dimension)
            )
        except db.AppDataUnavailable as exc:
            st.error(str(exc))
            return

        if len(totals) < 2 or len(by_dim) == 0:
            st.info(
                f"_{label} comparison requires postings from at least two "
                "distinct {label.lower()} values with extracted skills — the "
                "current snapshot does not provide sufficient data. This will "
                "appear automatically as more sources and countries are "
                "observed._"
            )
            continue

        comp = by_dim.merge(totals, on="dim_value", how="left")
        comp["demand_pct"] = (
            100.0 * comp["postings_with_skill"] / comp["postings"]
        ).round(1)
        comp["dim_value"] = comp["dim_value"].map(humanize_label)
        st.markdown(f"**Top skills by {label.lower()}**")
        st.dataframe(
            comp.rename(columns={
                "dim_value": label,
                "skill_key": "Skill",
                "postings_with_skill": "Distinct postings",
                "postings": f"{label} postings",
                "demand_pct": "Demand %",
            }),
            use_container_width=True,
            hide_index=True,
        )
        st.caption(
            "Demand % is computed within each dimension value (postings "
            "mentioning the skill ÷ postings observed for that value)."
        )
