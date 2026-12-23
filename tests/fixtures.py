"""Mock fixtures for dry-run testing of Bronze ingestion.

Synthetic data for the ISOLATED skillsignal.test schema only - never written
to production tables, never sent over the network, no credentials involved.
"""


def adzuna_job(job_id, title="Data Engineer", company="Acme Ltd",
               salary_min=50000, salary_max=70000, **extra):
    job = {
        "id": str(job_id),
        "title": title,
        "company": {"display_name": company},
        "location": {"display_name": "London, UK", "area": ["UK", "London"]},
        "created": "2026-12-20T10:00:00Z",
        "redirect_url": f"https://www.adzuna.com/details/{job_id}",
        "salary_min": salary_min,
        "salary_max": salary_max,
        "salary_is_predicted": "0",
        "description": "Build pipelines with Python, SQL and Spark.",
        "category": {"label": "IT Jobs", "tag": "it-jobs"},
    }
    job.update(extra)
    return job


def remotive_job(job_id, title="Data Engineer", company="RemoteOps", **extra):
    job = {
        "id": job_id,
        "url": f"https://remotive.com/remote-jobs/x/{job_id}",
        "title": title,
        "company_name": company,
        "category": "Software Development",
        "tags": ["python", "sql"],
        "job_type": "full_time",
        "candidate_required_location": "Europe",
        "salary": "",
        "publication_date": "2026-12-19T08:00:00Z",
        "description": "Data platform work.",
    }
    job.update(extra)
    return job


def adzuna_page(results, count=None):
    """A successful mock Adzuna search response."""
    return {"status": 200,
            "body": {"count": count if count is not None else len(results),
                      "results": results}}


def remotive_page(jobs):
    """A successful mock Remotive feed response."""
    return {"status": 200, "body": {"jobs": jobs}}
