"""Salary Intelligence page: typing counts, coverage, exclusions and the
verified-benchmark availability decision. Benchmarks are NEVER published
until salary currency and period are verified for a group — an informative
unavailable state is displayed instead of fabricated statistics."""
import streamlit as st

import config
import db
import queries
from formatting import fmt_int, fmt_pct


def render(snapshot):
    sid = snapshot["snapshot_id"]
    total = int(snapshot["silver_rows"])

    st.markdown("## Salary Intelligence")

    try:
        type_counts = db.fetch_analytical(
            sid, *queries.salary_type_counts(sid)
        )
        groups = db.fetch_analytical(
            sid, *queries.salary_currency_period_groups(sid)
        )
        verified = db.fetch_analytical(
            sid, *queries.salary_verified_groups(sid)
        )
        excluded = db.fetch_analytical(
            sid, *queries.salary_excluded_count(sid)
        )
    except db.AppDataUnavailable as exc:
        st.error(str(exc))
        return

    counts = {str(r.salary_type): int(r.postings) for r in type_counts.itertuples()}
    disclosed = counts.get("disclosed", 0)
    predicted = counts.get("predicted", 0)
    unknown = counts.get("unknown", 0)
    with_any = disclosed + predicted
    excluded_n = int(excluded["excluded"].iloc[0]) if not excluded.empty else 0

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Disclosed by source", fmt_int(disclosed),
              help="Salary bounds stated in the source posting.")
    k2.metric("Predicted by source", fmt_int(predicted),
              help="Bounds estimated by the source; treat as indicative only.")
    k3.metric("Not stated", fmt_int(unknown),
              help="No usable salary information in the source posting.")
    k4.metric("Salary data coverage", fmt_pct(with_any, total),
              help="Postings with disclosed or predicted bounds ÷ all observed postings.")

    if disclosed + predicted + unknown != total:
        st.warning(
            "Salary typing counts do not sum to the snapshot total — this is "
            "unexpected and is flagged rather than hidden."
        )

    st.markdown("### Salary typing and assumptions")
    if groups.empty:
        st.info("No postings in this snapshot carry salary bounds.")
    else:
        grp = groups.rename(columns={
            "salary_type": "Type",
            "salary_currency": "Currency",
            "salary_currency_assumed": "Currency assumed",
            "salary_period": "Period",
            "salary_period_assumed": "Period assumed",
            "postings": "Postings",
            "min_seen": "Lowest bound seen",
            "max_seen": "Highest bound seen",
        })
        st.dataframe(grp, use_container_width=True, hide_index=True)
        st.caption(
            "Assumption flags come from Silver typing: an assumed currency or "
            "period is inferred (not verified) and cannot support benchmark "
            "statistics. No cross-currency aggregation is ever performed."
        )

    if excluded_n:
        st.info(
            f"{fmt_int(excluded_n)} posting(s) carry an invalid salary range "
            "(flagged SALARY_OUTLIER). They are kept and flagged in Silver, "
            "displayed in the Job Explorer, but excluded from all salary "
            "statistics."
        )

    st.markdown("### Salary benchmarks")
    if verified.empty:
        st.warning(
            "**Benchmarks are unavailable.** No salary group in this snapshot "
            "has both a verified currency and a verified period. Until "
            "currency and period are verified, no minimum, median, average or "
            "range statistics are published — the app deliberately avoids "
            "computing benchmark figures from assumed currencies or annualized "
            "guesses. Individual bounds remain visible per posting in the Job "
            "Explorer."
        )
    else:
        bench = verified.rename(columns={
            "salary_currency": "Currency",
            "salary_period": "Period",
            "postings": "Postings",
            "min_salary": "Min",
            "max_salary": "Max",
            "avg_min": "Avg min",
            "avg_max": "Avg max",
        })
        st.caption(
            "Only groups with verified currency AND verified period, "
            "disclosed bounds only, SALARY_OUTLIER rows excluded."
        )
        st.dataframe(bench, use_container_width=True, hide_index=True)
