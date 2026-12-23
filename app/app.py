"""SkillSignal — Databricks App entry point (Streamlit).

Read-only job market intelligence served from the published SkillSignal Gold
snapshot. The snapshot pointer is resolved ONCE per Streamlit run
(``db.resolve_snapshot``) and that exact ``snapshot_id`` is passed into every
analytical query — so a failed pipeline run never breaks the app: the last
validated, published snapshot keeps serving, and unpublished snapshots are
never displayed (Phase 7/8 publication gate guarantees the pointer).
"""
import streamlit as st

import config
import db
from formatting import attribution_footer, fmt_datetime, fmt_int
from pages import (coverage_methodology, job_explorer, market_overview,
                   salary_intelligence, skill_intelligence)

st.set_page_config(
    page_title=f"{config.APP_NAME} — Job Market Intelligence",
    page_icon=config.APP_ICON,
    layout="wide",
    initial_sidebar_state="expanded",
)

PAGE_MODULES = {
    "market_overview": market_overview,
    "job_explorer": job_explorer,
    "skill_intelligence": skill_intelligence,
    "salary_intelligence": salary_intelligence,
    "coverage_methodology": coverage_methodology,
}

_PAGE_TITLES = {key: title for key, title, _ in config.PAGES}


def main():
    st.sidebar.markdown(f"# {config.APP_ICON} {config.APP_NAME}")
    st.sidebar.caption(config.TAGLINE)

    page_key = st.sidebar.selectbox(
        "Navigate",
        options=list(_PAGE_TITLES),
        format_func=lambda key: _PAGE_TITLES[key],
    )
    st.sidebar.divider()

    # -- resolve the published snapshot ONCE per Streamlit run --------------
    try:
        snapshot = db.resolve_snapshot()
    except db.AppDataUnavailable as exc:
        st.error(str(exc))
        st.info(
            "The application is read-only and stays available. If the problem "
            "persists, check the SQL warehouse status and the app permissions."
        )
        st.stop()

    st.sidebar.markdown(
        "**Published snapshot**  \n"
        f"`{snapshot['snapshot_id']}`  \n"
        f"{fmt_int(snapshot['silver_rows'])} postings · published "
        f"{fmt_datetime(snapshot['published_at'])}"
    )

    st.markdown(f"# {config.APP_ICON} {config.APP_NAME}")
    st.caption(config.APP_DESCRIPTION)

    PAGE_MODULES[page_key].render(snapshot)

    st.divider()
    st.caption(attribution_footer())


if __name__ == "__main__":
    main()
