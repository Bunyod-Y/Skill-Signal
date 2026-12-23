"""Single-process, same-origin SkillSignal API and SPA."""

import os
import re
from datetime import date
from pathlib import Path
from threading import Lock
from typing import Annotated, Literal
from urllib.parse import urlsplit
from uuid import uuid4

from cachetools import TTLCache
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field

DIST = Path(__file__).resolve().parent / "dist"


class Filters(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_max_length=150, str_strip_whitespace=True
    )
    country: str | None = None
    city: str | None = None
    role: str | None = None
    company: str | None = None
    title: str | None = None
    skill: str | None = None
    seniority: str | None = None
    work_mode: str | None = None
    employment_type: str | None = None
    contract_nature: str | None = None
    salary_type: str | None = None
    source: str | None = None
    date_from: date | None = None
    date_to: date | None = None
    search: str | None = None
    sort: Literal["newest", "oldest", "title", "company"] = "newest"
    page: int = Field(default=1, ge=1, le=1000000)
    size: int = Field(default=15, ge=1, le=50)


def clean_job(job):
    item = dict(job)
    url = item.get("posting_url") or ""
    try:
        link = urlsplit(url)
        if (
            link.scheme not in ("http", "https")
            or not link.hostname
            or link.username
            or "\\" in url
        ):
            item["posting_url"] = None
    except ValueError:
        item["posting_url"] = None
    lo, hi = item["salary_min_raw"], item["salary_max_raw"]
    if (
        item["excluded"]
        or item["salary_type"] == "unknown"
        or not (lo and hi and 0 < lo <= hi)
    ):
        item["salary_min_raw"] = item["salary_max_raw"] = None
    return item


def create_app():
    hosted = bool(os.getenv("DATABRICKS_APP_NAME") or os.getenv("DATABRICKS_APP_PORT"))
    demo = not hosted and os.getenv("SKILLSIGNAL_DEMO") == "1"
    if demo:
        import fixtures as data
    else:
        import gold as data

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    # The client cannot supply an arbitrary snapshot ID, even one still being built.
    pins = TTLCache(maxsize=4096, ttl=3600)
    lock = Lock()

    @app.middleware("http")
    async def protect(request: Request, call_next):
        try:
            result = await call_next(request)
        except Exception:  # noqa: BLE001 - sanitize all connector and driver exceptions
            result = JSONResponse(
                {"detail": "Published data is temporarily unavailable."}, 503
            )
        result.headers["Cache-Control"] = (
            "private, no-store"
            if not request.url.path.startswith("/assets/")
            else "public, max-age=31536000, immutable"
        )
        result.headers["X-Content-Type-Options"] = "nosniff"
        result.headers["Referrer-Policy"] = "no-referrer"
        return result

    @app.exception_handler(RequestValidationError)
    async def bad_filter(request, exc):
        return JSONResponse({"detail": "Check your filters and try again."}, 422)

    def resolve(x_snapshot: Annotated[str, Header()]):
        with lock:
            sid = pins.get(x_snapshot)
        if sid is None:
            raise HTTPException(409, "Refresh to see the latest published snapshot.")
        return sid

    pinned = Annotated[int, Depends(resolve)]

    @app.get("/api/snapshot")
    def snapshot(request: Request):
        row = data.pointer()
        token = uuid4().hex
        with lock:
            pins[token] = int(row["snapshot_id"])
        name = (
            request.headers.get("x-forwarded-preferred-username", "") if hosted else ""
        )
        parts = re.findall(r"[^\W\d_]+", name.split("@")[0])
        initials = "".join(p[0] for p in parts[:2]).upper()
        return {
            "id": str(row["snapshot_id"]),
            "published": row["published_at"],
            "built": row["built_at"],
            "total": row["silver_rows"],
            "demo": demo,
            "initials": initials,
            "pin": token,
        }

    @app.get("/api/summary")
    def summary(sid: pinned):
        return data.summary(sid)

    @app.get("/api/analytics")
    def analytics(sid: pinned):
        return data.analytics(sid)

    @app.get("/api/comparison")
    def comparison(sid: pinned, dimension: Literal["country_code", "canonical_role"]):
        return data.compare(sid, dimension)

    @app.get("/api/limitations")
    def limitations(sid: pinned):
        return data.unknowns(sid)

    @app.get("/api/salaries")
    def salaries(sid: pinned):
        return data.salaries(sid)

    @app.get("/api/cities")
    def cities(sid: pinned, country: Annotated[str | None, Query(max_length=8)] = None):
        return data.cities(sid, country)

    @app.get("/api/jobs")
    def jobs(sid: pinned, filters: Annotated[Filters, Query()]):
        result = data.jobs(sid, filters)
        return {
            "total": result["total"],
            "items": [clean_job(row) for row in result["items"]],
        }

    app.mount("/assets", StaticFiles(directory=DIST / "assets", check_dir=False))

    @app.get("/{page}")
    @app.get("/")
    def frontend(page: str = ""):
        if page in ("layers.svg", "brand.svg"):
            return FileResponse(DIST / page)
        if page not in ("", "jobs", "skills", "salaries", "methodology"):
            raise HTTPException(404)
        return FileResponse(DIST / "index.html")

    return app


app = create_app()
if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0" if os.getenv("DATABRICKS_APP_PORT") else "127.0.0.1",
        port=int(os.getenv("DATABRICKS_APP_PORT", "8000")),
    )
