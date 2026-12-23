"""Job Explorer page: searchable, filterable listings with server-side
pagination. All filtering runs in parameterized SQL on the warehouse — the app
never loads the full dataset into memory, and cache keys include the snapshot
ID plus every filter parameter (see db.py).
"""
import math

import pandas as pd
import streamlit as st

import config
import db
import queries
from formatting import (attribution_markdown, fmt_date, fmt_int, humanize,
                        humanize_label, salary_range, salary_type_label)

ALL = "All"


def _distinct(sid, build, *args):
    """Fetch whitelisted filter options; never raises into the UI."""
    try:
        df = db.fetch_analytical(sid, *build(sid, *args))
    except db.AppDataUnavailable:
        return []
    return [v for v in df["value"].dropna().tolist() if str(v).strip()]


def _selectbox(col, label, values):
    options = [ALL] + sorted(values)
    choice = col.selectbox(label, options, key=f"f_{label}")
    return None if choice == ALL else choice


def render(snapshot):
    sid = snapshot["snapshot_id"]

    st.markdown("## Job Explorer")
    st.caption(
        "Search observed postings and open the original listing on the source "
        "site. Rows are postings observed in the current snapshot — not "
        "confirmed active vacancies."
    )

    # ------------------------------------------------------------- filters
    countries = _distinct(sid, queries.explorer_filter_options, "country")
    roles = _distinct(sid, queries.explorer_filter_options, "role")
    seniorities = _distinct(sid, queries.explorer_filter_options, "seniority")
    work_modes = _distinct(sid, queries.explorer_filter_options, "work_mode")
    employments = _distinct(sid, queries.explorer_filter_options, "employment_type")
    contracts = _distinct(sid, queries.explorer_filter_options, "contract_nature")
    salary_types = _distinct(sid, queries.explorer_filter_options, "salary_type")
    sources = _distinct(sid, queries.explorer_filter_options, "source")
    skills = _distinct(sid, queries.explorer_skill_options)

    r1 = st.columns([2.5, 1, 1, 1])
    search = r1[0].text_input(
        "Search title or company", value="", key="explorer_search"
    )
    country = _selectbox(r1[1], "Country", countries)
    role = _selectbox(r1[2], "Role", roles)
    source = _selectbox(r1[3], "Source", sources)

    r2 = st.columns(6)
    seniority = _selectbox(r2[0], "Seniority", seniorities)
    work_mode = _selectbox(r2[1], "Work mode", work_modes)
    employment = _selectbox(r2[2], "Employment", employments)
    contract = _selectbox(r2[3], "Contract", contracts)
    salary_type = _selectbox(r2[4], "Salary", salary_types)
    skill = _selectbox(r2[5], "Skill", skills)

    country_for_cities = country or None
    cities = _distinct(sid, queries.explorer_city_options, country_for_cities)
    r3 = st.columns([2, 2, 2])
    city = _selectbox(r3[0], "City", cities)
    dates = r3[1].date_input(
        "Publication date range", value=(), key="explorer_dates"
    )
    date_from = str(dates[0]) if len(dates) >= 1 and dates[0] else None
    date_to = str(dates[1]) if len(dates) >= 2 and dates[1] else None

    filters = {
        "search": search,
        "country": country,
        "city": city,
        "role": role,
        "seniority": seniority,
        "work_mode": work_mode,
        "employment_type": employment,
        "contract_nature": contract,
        "source": source,
        "salary_type": salary_type,
        "skill": skill,
        "date_from": date_from,
        "date_to": date_to,
    }

    # ------------------------------------------------------ count + paging
    try:
        count_df = db.fetch_analytical(sid, *queries.explorer_count(sid, filters))
        count = int(count_df["matching"].iloc[0])
    except db.AppDataUnavailable as exc:
        st.error(str(exc))
        return

    page_size = st.selectbox(
        "Rows per page", config.PAGE_SIZE_OPTIONS,
        index=config.PAGE_SIZE_OPTIONS.index(config.PAGE_SIZE_DEFAULT),
    )
    page_count = max(1, math.ceil(count / page_size))

    signature = (tuple(sorted(filters.items())), page_size)
    if st.session_state.get("explorer_signature") != signature:
        st.session_state.explorer_page = 1
        st.session_state.explorer_signature = signature
    page = st.session_state.get("explorer_page", 1)

    if count == 0:
        st.info(
            "No postings match the current filters. Adjust or clear a filter "
            "to see more results."
        )
        return

    nav = st.columns([1, 2, 1])
    if nav[0].button("← Previous", disabled=page <= 1, use_container_width=True):
        st.session_state.explorer_page = page - 1
        st.rerun()
    nav[1].markdown(f"**{fmt_int(count)}** matching postings · page {page} of {page_count}")
    nav[1].caption("Filtering and pagination run in SQL on the warehouse snapshot.")
    if nav[2].button("Next →", disabled=page >= page_count, use_container_width=True):
        st.session_state.explorer_page = page + 1
        st.rerun()

    offset = (page - 1) * page_size
    try:
        rows = db.fetch_analytical(
            sid, *queries.explorer_page(sid, filters, limit=page_size, offset=offset)
        )
    except db.AppDataUnavailable as exc:
        st.error(str(exc))
        return

    # ------------------------------------------------------------ listing
    display = pd.DataFrame({
        "Posted": rows["posted_at"].map(fmt_date),
        "Title": rows["title_raw"].map(humanize),
        "Company": rows["company_norm"].map(humanize),
        "Country": rows["country_code"].map(humanize),
        "City": rows["city"].map(humanize),
        "Role": rows["canonical_role"].map(humanize_label),
        "Seniority": rows["seniority"].map(humanize_label),
        "Work mode": rows["work_mode"].map(humanize_label),
        "Employment": rows["employment_type"].map(humanize_label),
        "Contract": rows["contract_nature"].map(humanize_label),
        "Skills": rows["skills"].map(lambda s: ", ".join(s) if s is not None else ""),
        "Salary": [
            salary_range(lo, hi, cur, per)
            for lo, hi, cur, per in zip(
                rows["salary_min_raw"], rows["salary_max_raw"],
                rows["salary_currency"], rows["salary_period"],
            )
        ],
        "Salary type": rows["salary_type"].map(salary_type_label),
        "Source": rows["source"].map(humanize),
        "Link": rows["posting_url"],
    })

    st.dataframe(
        display,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Link": st.column_config.LinkColumn(
                "Original posting", display_text="Open ↗", width="small"
            ),
            "Title": st.column_config.TextColumn("Title", width="large"),
        },
    )

    present = sorted({s for s in rows["source"].dropna().tolist() if s})
    attributions = " · ".join(attribution_markdown(s) for s in present)
    st.caption(
        "Original postings open on the source site. "
        + (attributions if attributions else "Data © the respective source.")
    )
