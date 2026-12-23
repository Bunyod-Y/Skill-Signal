"""Optional local Spark regression harness. No credentials or remote session."""

import importlib.util
import os
import sys
from contextlib import chdir
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.update(PYSPARK_PYTHON=sys.executable, SPARK_LOCAL_IP="127.0.0.1")
from pyspark.sql import SparkSession

import fixtures
import gold
from server import Filters

spec = importlib.util.spec_from_file_location(
    "legacy_tests", ROOT.parent / "tests/test_app_queries.py"
)
legacy = importlib.util.module_from_spec(spec)
sys.path.insert(0, str(ROOT.parent / "app"))
try:
    spec.loader.exec_module(legacy)
finally:
    sys.path.remove(str(ROOT.parent / "app"))


def prepare(spark):
    # Inline synthetic data only. Source key is required by the old assertions.
    rows = []
    for r in fixtures.ROWS:
        skills = "array(" + ",".join(map(repr, r["skills"])) + ")"
        flags = "array('SALARY_OUTLIER')" if r["excluded"] else "array()"
        values = ", ".join(
            "NULL" if r[k] is None else repr(r[k])
            for k in (
                "posting_key",
                "title_raw",
                "city",
                "company",
                "seniority",
                "work_mode",
                "employment_type",
                "contract_nature",
                "salary_type",
                "posted_at",
            )
        )
        rows.append(f"({values},{skills},{flags})")
    spark.sql(f"""SELECT *,1L AS snapshot_id,'GB' AS country_code,'data_engineer' AS canonical_role,
        'adzuna' AS source, lower(company_raw) AS company_norm, 1.0 AS salary_min_raw,2.0 AS salary_max_raw,
        'GBP' AS salary_currency,'annual' AS salary_period,true AS salary_currency_assumed,true AS salary_period_assumed,
        'https://example.invalid/' AS posting_url
        FROM VALUES {",".join(rows)} AS v(posting_key,title_raw,city,company_raw,seniority,work_mode,employment_type,
        contract_nature,salary_type,posted_at,skills,dq_flags)""").createOrReplaceTempView(
        "job_explorer_snap"
    )
    spark.sql("""SELECT snapshot_id,skill_key,count(*) AS postings_with_skill FROM job_explorer_snap
        LATERAL VIEW explode(skills) e AS skill_key GROUP BY snapshot_id,skill_key""").createOrReplaceTempView(
        "skill_daily_metrics_snap"
    )
    spark.sql(
        "SELECT 1L AS snapshot_id,50 AS silver_rows,current_timestamp() AS published_at,current_timestamp() AS built_at"
    ).createOrReplaceTempView("current_snapshot")
    cols = ", ".join(
        f"{v!r} AS {k}" for k, v in fixtures.summary(1)["coverage"][0].items()
    )
    spark.sql("SELECT 1L AS snapshot_id," + cols).createOrReplaceTempView(
        "source_coverage_snap"
    )


def run(spark):
    def execute(sql, args=None):
        assert sql.strip().upper().startswith("SELECT")
        return spark.sql(sql.replace("skillsignal.gold.", ""), args=args)

    local = SimpleNamespace(sql=execute)
    for index in [0, 2, 3]:
        name, fn = legacy.GROUPS[index]
        fn(local)
        print("PASS local", name, flush=True)

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def cursor(self):
            return self

        def execute(self, sql, parameters):
            legacy._assert_read_only("v2", sql)
            self.rows = execute(sql, parameters).collect()

        def fetchall(self):
            return self.rows

    with patch.object(gold, "connect", Cursor):
        sid = gold.pointer()["snapshot_id"]
        summary = gold.summary(sid)
        assert summary["companies"] == 40 and summary["ranking"] == fixtures.RANKING
        assert gold.analytics(sid)["pairs"]
        assert gold.compare(sid, "country_code")["totals"][0]["postings"] == 50
        assert gold.cities(sid, "GB") == fixtures.cities(sid, "GB")
        assert gold.unknowns(sid)["skills_empty"] == 26
        assert not gold.salaries(sid)["verified"]
        for query, n in [
            ({"search": "python"}, 9),
            ({"skill": "sql"}, 10),
            ({"title": "cloud"}, 13),
            ({"company": "Company 01"}, 2),
            ({"work_mode": "remote"}, 7),
        ]:
            assert gold.jobs(sid, Filters(**query))["total"] == n
        print("PASS v2 query paths")


if __name__ == "__main__":
    with chdir(sys.prefix):
        session = (
            SparkSession.builder.master("local[2]")
            .appName("SkillSignal-local")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        try:
            prepare(session)
            run(session)
        finally:
            session.stop()
