"""Local-only synthetic listings. Marginal counts follow docs/data-contracts.md §9.
All associations, job titles, locations, employers and the daily series are illustrative.
"""

from collections import Counter
from itertools import combinations

PUBLISHED = "2026-12-22T18:07:21Z"
DAYS = [22, 22, 21, 21, 21] + [20] * 9 + [19] * 6 + [18] * 12 + [17] * 8 + [16] * 10
TAGS = {
    "sql": [0, 1, 3, 5, 6, 9, 12, 14, 18, 21],
    "python": [0, 2, 3, 5, 8, 11, 13, 15, 19],
    "azure": [1, 2, 4, 7, 10, 16, 22],
    "dbt": [0, 3, 6, 8, 17, 23],
    "databricks": [1, 4, 7, 9, 20],
    "aws": [5, 11, 15],
    "spark": [2, 10],
    "snowflake": [6, 14],
    "kubernetes": [12],
}
OPTIONS = {
    "role": "canonical_role",
    "country": "country_code",
    **{
        k: k
        for k in (
            "seniority",
            "employment_type",
            "work_mode",
            "source",
            "salary_type",
            "contract_nature",
        )
    },
}


def fixture(i, day):
    city = (
        ["London", "Manchester", "Bristol", "Edinburgh", "Leeds"][i % 5]
        if i < 38
        else None
    )
    titles = [
        "Data Engineer",
        "Cloud Data Engineer",
        "Data Platform Engineer",
        "Analytics Data Engineer",
    ]
    mode = (
        ["remote", "hybrid", "onsite", "unknown"] * 7
        + ["hybrid", "onsite"]
        + ["unknown"] * 20
    )[i]
    return {
        "posting_key": f"example-{i:02}",
        "source": "demo",
        "title_raw": "Lead Data Engineer" if i in (3, 11) else titles[i % 4],
        "country_code": "GB",
        "city": city,
        "canonical_role": "data_engineer",
        "company": f"Example Company {i % 40 + 1:02}",
        "seniority": "lead" if i in (3, 11) else "unknown",
        "work_mode": mode,
        "employment_type": "full_time" if i < 31 else "unknown",
        "contract_nature": "permanent"
        if i < 10
        else "contract"
        if i < 23
        else "unknown",
        "skills": [s for s, ids in TAGS.items() if i in ids],
        "salary_type": "disclosed" if i % 2 == 0 or i == 49 else "predicted",
        "salary_min_raw": None,
        "salary_max_raw": None,
        "salary_currency": "GBP",
        "salary_period": "annual",
        "salary_currency_assumed": True,
        "salary_period_assumed": True,
        "excluded": i == 49,
        "posted_at": f"2026-12-{day}T09:00:00Z",
        "posting_url": None,
    }


ROWS = [fixture(i, d) for i, d in enumerate(DAYS)]
RANKING = [
    {"skill_key": k, "postings_with_skill": len(v)}
    for k, v in sorted(TAGS.items(), key=lambda pair: (-len(pair[1]), pair[0]))
]


def pointer():
    return {
        "snapshot_id": 1,
        "published_at": PUBLISHED,
        "built_at": "2026-12-22T18:06:57Z",
        "silver_rows": len(ROWS),
    }


def summary(sid):
    keys = ("role", "country", "seniority", "work_mode", "employment_type")
    groups = Counter(tuple(row[OPTIONS[k]] for k in keys) for row in ROWS)
    companies = len({r["company"] for r in ROWS})
    matched = sum(bool(r["skills"]) for r in ROWS)
    coverage = {
        "source": "demo",
        "country_code": "GB",
        "postings_observed": len(ROWS),
        "postings_new_in_snapshot": len(ROWS),
        "distinct_companies": companies,
        "postings_with_skills": matched,
        "postings_without_skills": len(ROWS) - matched,
        "postings_salary_disclosed": 26,
        "postings_salary_predicted": 24,
        "postings_salary_unknown": 0,
        "postings_salary_excluded_from_stats": 1,
        "first_posted_at": ROWS[-1]["posted_at"],
        "last_posted_at": ROWS[0]["posted_at"],
        "last_ingested_at": PUBLISHED,
        "last_observed_at": PUBLISHED,
    }
    return {
        "companies": companies,
        "remote": sum(r["work_mode"] == "remote" for r in ROWS),
        "options": {k: sorted({r[v] for r in ROWS}) for k, v in OPTIONS.items()},
        "groups": [dict(zip(keys, g), postings=n) for g, n in groups.items()],
        "coverage": [coverage],
        "ranking": RANKING,
    }


def analytics(sid):
    counts = Counter(p for r in ROWS for p in combinations(sorted(r["skills"]), 2))
    dates = sorted({r["posted_at"][:10] for r in ROWS})
    trend = []
    for date in dates:
        posted = [r for r in ROWS if r["posted_at"].startswith(date)]
        trend.append(
            {
                "posted_date": date,
                "postings": len(posted),
                "companies": len({r["company"] for r in posted}),
            }
        )
    return {
        "trend": trend,
        "pairs": [
            {"skill_1": a, "skill_2": b, "postings_together": n}
            for (a, b), n in counts.most_common(20)
        ],
    }


def compare(sid, dimension):
    value = ROWS[0][dimension]
    return {
        "skills": [dict(r, dim_value=value) for r in RANKING],
        "totals": [{"dim_value": value, "postings": len(ROWS)}],
    }


def cities(sid, country):
    return sorted(
        {
            r["city"]
            for r in ROWS
            if r["city"] and (not country or r["country_code"] == country)
        }
    )


def unknowns(sid):
    return {
        "postings_total": len(ROWS),
        "seniority_unknown": 48,
        "work_mode_unknown": 27,
        "employment_unknown": 19,
        "city_missing": 12,
        "skills_empty": 26,
        "location_vague": 12,
    }


def salaries(sid):
    return {
        "groups": [
            {
                "salary_type": k,
                "salary_currency": "GBP",
                "salary_period": "annual",
                "salary_currency_assumed": True,
                "salary_period_assumed": True,
                "postings": n,
            }
            for k, n in (("disclosed", 26), ("predicted", 24))
        ],
        "verified": [],
    }


def jobs(sid, filters):
    def matches(row):
        for key, col in {**OPTIONS, "city": "city"}.items():
            if getattr(filters, key) and getattr(filters, key) != row[col]:
                return False
        text = " ".join([row["title_raw"], row["company"], *row["skills"]])
        for key, field in (
            ("title", row["title_raw"]),
            ("company", row["company"]),
            ("search", text),
        ):
            if (getattr(filters, key) or "").lower() not in field.lower():
                return False
        date = row["posted_at"][:10]
        return (
            (not filters.skill or filters.skill in row["skills"])
            and (not filters.date_from or date >= str(filters.date_from))
            and (not filters.date_to or date <= str(filters.date_to))
        )

    items = list(filter(matches, ROWS))
    field = {"title": "title_raw", "company": "company"}.get(filters.sort, "posted_at")
    items.sort(key=lambda r: r[field], reverse=filters.sort == "newest")
    start = (filters.page - 1) * filters.size
    return {"total": len(items), "items": items[start : start + filters.size]}
