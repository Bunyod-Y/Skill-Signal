"""SkillSignal app configuration: identity, warehouse target, labels, theme.

Pure constants only — no Streamlit, no SQL, no I/O. Safe to import from tests.
"""
import os

# ------------------------------------------------------------------ identity
APP_NAME = "SkillSignal"
TAGLINE = "Read the data job market."
APP_ICON = "📡"

APP_DESCRIPTION = (
    "Read-only job market intelligence computed from the published SkillSignal "
    "Gold snapshot. Figures describe observed job postings — they are not "
    "confirmed active vacancies and not the entire labor market."
)

# --------------------------------------------------- data platform (read-only)
WAREHOUSE_HTTP_PATH = os.environ.get(
    "DATABRICKS_HTTP_PATH", "/sql/1.0/warehouses/b1f137be511490e8"
)

CATALOG = "skillsignal"
GOLD = "skillsignal.gold"

# Snapshot-scoped serving tables (ALWAYS filtered by the resolved snapshot_id)
T_JOB_EXPLORER = f"{GOLD}.job_explorer_snap"
T_ROLE_DAILY = f"{GOLD}.role_daily_metrics_snap"
T_SKILL_DAILY = f"{GOLD}.skill_daily_metrics_snap"
T_SOURCE_COVERAGE = f"{GOLD}.source_coverage_snap"
T_CURRENT_SNAPSHOT = f"{GOLD}.current_snapshot"

# ------------------------------------------------------------------- caching
CACHE_TTL_SECONDS = 300  # cache keys already include snapshot_id + all filters

# --------------------------------------------------------- explorer paging
PAGE_SIZE_DEFAULT = 15
PAGE_SIZE_OPTIONS = [10, 15, 25, 50]

# ------------------------------------------- branding / accessibility theme
# Okabe-Ito color-blind-safe palette, used for categorical chart accents.
CHART_PALETTE = [
    "#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#F0E442",
]

# ------------------------------------------- source attribution (contractual)
SOURCE_ATTRIBUTIONS = {
    "adzuna": {
        "label": "The Adzuna API",
        "url": "https://www.adzuna.com",
        "note": "Free tier, personal/academic research use with attribution.",
    },
}

# --------------------------------------------------------------- page registry
PAGES = [
    ("market_overview", "Market Overview", "📈"),
    ("job_explorer", "Job Explorer", "🔎"),
    ("skill_intelligence", "Skill Intelligence", "🛠️"),
    ("salary_intelligence", "Salary Intelligence", "💷"),
    ("coverage_methodology", "Data Coverage & Methodology", "📜"),
]

# ---------------------------------------------------------------- label maps
UNKNOWN_LABEL = "unknown"

SALARY_TYPE_LABELS = {
    "disclosed": "Disclosed by source",
    "predicted": "Predicted by source",
    "unknown": "Not stated",
}

SALARY_CURRENCY_SYMBOLS = {"GBP": "£", "EUR": "€", "USD": "$"}
