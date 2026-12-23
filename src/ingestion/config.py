"""Ingestion configuration: source settings and environment-driven table targets.

Production and test environments are fully isolated: choosing a target
switches every table reference. External requests are gated by BudgetGuard
(activation + budget) and, additionally, by target.allow_external_calls.
"""
from dataclasses import dataclass
from typing import Optional, Tuple

PROD_BRONZE = {
    "adzuna": "skillsignal.bronze.adzuna_jobs",
    "remotive": "skillsignal.bronze.remotive_jobs",
}
TEST_BRONZE = {
    "adzuna": "skillsignal.test.bronze_adzuna_jobs",
    "remotive": "skillsignal.test.bronze_remotive_jobs",
}
PROD_METADATA_SCHEMA = "skillsignal.metadata"
TEST_METADATA_SCHEMA = "skillsignal.test"


@dataclass(frozen=True)
class SourceSettings:
    name: str
    base_url: str
    countries: Optional[Tuple[str, ...]]  # None = single global scope (Remotive)
    paginate: bool
    results_per_page: int
    max_pages: int
    max_days_old: Optional[int]  # incremental collection window (Adzuna max_days_old)
    timeout_s: int = 30
    max_retries: int = 3
    backoff_base_s: float = 2.0
    min_request_interval_s: float = 0.5


ADZUNA_SETTINGS = SourceSettings(
    name="adzuna",
    base_url="https://api.adzuna.com/v1/api/jobs",
    countries=("gb", "de", "fr", "nl", "pl"),
    paginate=True,
    results_per_page=50,
    max_pages=4,
    max_days_old=7,
)

REMOTIVE_SETTINGS = SourceSettings(
    name="remotive",
    base_url="https://remotive.com/api/remote-jobs",
    countries=None,  # single scope; relevance filtering happens in memory
    paginate=False,
    results_per_page=50,
    max_pages=1,
    max_days_old=None,
    min_request_interval_s=1.0,  # free public feed: be polite
)


@dataclass(frozen=True)
class IngestionTarget:
    env: str
    bronze_tables: dict
    metadata_schema: str
    allow_external_calls: bool = False  # False in BOTH envs until sources are approved


def target_for(env: str) -> IngestionTarget:
    if env == "prod":
        return IngestionTarget("prod", PROD_BRONZE, PROD_METADATA_SCHEMA, False)
    if env == "test":
        return IngestionTarget("test", TEST_BRONZE, TEST_METADATA_SCHEMA, False)
    raise ValueError(f"Unknown environment: {env}")


@dataclass(frozen=True)
class SilverTarget:
    """Table set for Bronze -> Silver processing (Phase 6).

    Production and test environments are fully isolated, mirroring the
    ingestion targets. Test mirrors live flat in skillsignal.test.
    """
    env: str
    bronze_tables: dict
    metadata_schema: str
    job_postings_table: str
    job_postings_history_table: str
    job_skills_table: str
    quarantine_table: str


PROD_SILVER = SilverTarget(
    "prod", PROD_BRONZE, PROD_METADATA_SCHEMA,
    "skillsignal.silver.job_postings",
    "skillsignal.silver.job_postings_history",
    "skillsignal.silver.job_skills",
    "skillsignal.quarantine.job_postings",
)

TEST_SILVER = SilverTarget(
    "test", TEST_BRONZE, TEST_METADATA_SCHEMA,
    "skillsignal.test.job_postings",
    "skillsignal.test.job_postings_history",
    "skillsignal.test.job_skills",
    "skillsignal.test.quarantine_job_postings",
)


def silver_target_for(env: str) -> SilverTarget:
    if env == "prod":
        return PROD_SILVER
    if env == "test":
        return TEST_SILVER
    raise ValueError(f"Unknown environment: {env}")


@dataclass(frozen=True)
class GoldTarget:
    """Table/view set for Silver -> Gold publication (Phase 7).

    Production and test environments are fully isolated. Test mirrors and
    test-pinned views live in skillsignal.test; the registry is mirrored too
    so failed-publication tests never touch metadata.snapshot_registry.
    """
    env: str
    job_postings_table: str
    job_skills_table: str
    quarantine_table: str
    job_explorer_table: str
    role_metrics_table: str
    skill_metrics_table: str
    source_coverage_table: str
    current_snapshot_table: str
    registry_table: str
    job_explorer_view: str
    market_overview_view: str
    salary_benchmarks_view: str


PROD_GOLD = GoldTarget(
    "prod",
    "skillsignal.silver.job_postings",
    "skillsignal.silver.job_skills",
    "skillsignal.quarantine.job_postings",
    "skillsignal.gold.job_explorer_snap",
    "skillsignal.gold.role_daily_metrics_snap",
    "skillsignal.gold.skill_daily_metrics_snap",
    "skillsignal.gold.source_coverage_snap",
    "skillsignal.gold.current_snapshot",
    "skillsignal.metadata.snapshot_registry",
    "skillsignal.gold.v_job_explorer",
    "skillsignal.gold.v_market_overview",
    "skillsignal.gold.v_salary_benchmarks",
)

TEST_GOLD = GoldTarget(
    "test",
    "skillsignal.test.job_postings",
    "skillsignal.test.job_skills",
    "skillsignal.test.quarantine_job_postings",
    "skillsignal.test.job_explorer_snap",
    "skillsignal.test.role_daily_metrics_snap",
    "skillsignal.test.skill_daily_metrics_snap",
    "skillsignal.test.source_coverage_snap",
    "skillsignal.test.current_snapshot",
    "skillsignal.test.snapshot_registry",
    "skillsignal.test.v_job_explorer",
    "skillsignal.test.v_market_overview",
    "skillsignal.test.v_salary_benchmarks",
)


def gold_target_for(env: str) -> GoldTarget:
    if env == "prod":
        return PROD_GOLD
    if env == "test":
        return TEST_GOLD
    raise ValueError(f"Unknown environment: {env}")
