"""API, isolation, Gold binding, and caching contracts. No network."""

import os
import re
import shutil
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

import fixtures
import gold
from server import Filters, clean_job, create_app


def test_databricks_source_root_can_start(tmp_path):
    source_root = Path(__file__).resolve().parents[1]
    for filename in ("server.py", "gold.py", "gold_queries.py"):
        shutil.copy2(source_root / filename, tmp_path)

    env = {**os.environ, "DATABRICKS_APP_PORT": "8000", "SKILLSIGNAL_DEMO": "1"}
    env.pop("PYTHONPATH", None)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import server; assert 'fixtures' not in sys.modules",
        ],
        check=False,
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("SKILLSIGNAL_DEMO", "1")
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    monkeypatch.delenv("DATABRICKS_APP_PORT", raising=False)
    monkeypatch.setattr(
        gold, "connect", Mock(side_effect=AssertionError("unexpected connection"))
    )
    with TestClient(create_app()) as c:
        snapshot = c.get("/api/snapshot").json()
        assert snapshot["demo"] and snapshot["total"] == 50
        c.headers["X-Snapshot"] = snapshot["pin"]
        yield c
    gold.connect.assert_not_called()


def test_overview(client):
    s = client.get("/api/summary").json()
    assert (s["companies"], s["remote"]) == (40, 7)
    assert sum(g["postings"] for g in s["groups"]) == 50
    assert s["coverage"][0]["postings_with_skills"] == 24
    for r in s["ranking"]:
        assert (
            client.get("/api/jobs", params={"skill": r["skill_key"]}).json()["total"]
            == r["postings_with_skill"]
        )
    a = client.get("/api/analytics").json()
    assert sum(t["postings"] for t in a["trend"]) == 50 and a["pairs"]
    assert client.get("/api/limitations").json()["skills_empty"] == 26
    assert "London" in client.get("/api/cities?country=GB").json()
    for dim in ["country_code", "canonical_role"]:
        assert (
            client.get("/api/comparison?dimension=" + dim).json()["totals"][0][
                "postings"
            ]
            == 50
        )
    salaries = client.get("/api/salaries").json()
    assert not salaries["verified"] and [g["postings"] for g in salaries["groups"]] == [
        26,
        24,
    ]


@pytest.mark.parametrize(
    "query,total",
    [
        ("search=PyThOn", 9),
        ("role=data_engineer&country=GB", 50),
        ("title=cloud", 13),
        ("company=company%2001", 2),
        ("city=London&work_mode=remote", 2),
        ("skill=sql", 10),
        ("date_from=2026-12-22", 2),
        ("date_to=2026-12-20", 45),
        ("seniority=lead", 2),
        ("salary_type=disclosed", 26),
        ("source=demo", 50),
        ("employment_type=full_time", 31),
        ("contract_nature=permanent", 10),
        ("search=absent", 0),
    ],
)
def test_filter(client, query, total):
    result = client.get("/api/jobs?" + query).json()
    assert result["total"] == total and len(result["items"]) == min(total, 15)


def test_pagination(client):
    pages = [client.get(f"/api/jobs?page={p}").json()["items"] for p in range(1, 5)]
    assert list(map(len, pages)) == [15, 15, 15, 5]
    assert len({job["posting_key"] for page in pages for job in page}) == 50
    assert all(
        not j["posting_url"] and not j["salary_min_raw"] for page in pages for j in page
    )
    assert (
        client.get("/api/jobs?sort=oldest").json()["items"][0]["posted_at"][:10]
        == "2026-12-16"
    )


def test_rejected_requests(client):
    assert client.get("/api/jobs", headers={"X-Snapshot": "1"}).status_code == 409
    assert client.post("/api/jobs").status_code == 405
    for query in [
        "size=51",
        "page=0",
        "snapshot_id=2",
        "sort=arbitrary",
        "date_from=nope",
        "search=" + "x" * 151,
    ]:
        assert client.get("/api/jobs?" + query).status_code == 422
    assert client.get("/api/comparison?dimension=posting_key").status_code == 422


def test_no_implicit_demo(monkeypatch):
    monkeypatch.delenv("SKILLSIGNAL_DEMO", raising=False)
    monkeypatch.delenv("DATABRICKS_HTTP_PATH", raising=False)
    assert TestClient(create_app()).get("/api/snapshot").status_code == 503
    monkeypatch.setenv("SKILLSIGNAL_DEMO", "1")
    monkeypatch.setenv("DATABRICKS_APP_NAME", "test")
    monkeypatch.setattr(gold, "pointer", Mock(side_effect=RuntimeError("SECRET host")))
    r = TestClient(create_app()).get("/api/snapshot")
    assert r.status_code == 503 and "SECRET" not in r.text


def test_server_pins_published_id(monkeypatch):
    monkeypatch.delenv("SKILLSIGNAL_DEMO", raising=False)
    pointer = Mock(
        side_effect=[dict(fixtures.pointer(), snapshot_id=s) for s in [42, 43]]
    )
    monkeypatch.setattr(gold, "pointer", pointer)
    monkeypatch.setattr(gold, "unknowns", lambda sid: {"seen": sid})
    c = TestClient(create_app())
    pins = [c.get("/api/snapshot").json()["pin"] for _ in range(2)]
    for i in [1, 0, 1]:
        assert c.get("/api/limitations", headers={"X-Snapshot": pins[i]}).json() == {
            "seen": 42 + i
        }
    assert pointer.call_count == 2


def test_job_safety():
    good = dict(
        fixtures.ROWS[0],
        posting_url="https://example.invalid/a",
        salary_min_raw=1,
        salary_max_raw=2,
    )
    assert clean_job(good) == good
    assert not clean_job(dict(good, excluded=True))["salary_min_raw"]
    assert not clean_job(dict(good, salary_min_raw=0))["salary_max_raw"]
    assert not clean_job(dict(good, posting_url="javascript:alert(1)"))["posting_url"]


def test_query_parameters():
    value = "' OR 1=1 --"
    filters = Filters(
        company=value,
        search=value,
        city=value,
        title=value,
        skill=value,
        page=3,
        size=10,
    )
    for count in (True, False):
        sql, args = gold.job_query(42, filters, count)
        assert (
            sql.startswith("SELECT") and value not in sql and args["snapshot_id"] == 42
        )
        assert set(re.findall(r":(\w+)", sql)) == set(args)
        if not count:
            assert (
                args["offset"] == 20
                and "posting_key ASC LIMIT :limit OFFSET :offset" in sql
            )


def test_cache_scope(monkeypatch):
    cursor = Mock()
    cursor.fetchall.return_value = []
    conn = Mock()
    conn.cursor.return_value = nullcontext(cursor)
    monkeypatch.setattr(gold, "connect", lambda: nullcontext(conn))
    gold._cache.clear()
    for sid in [11, 11, 12]:
        with gold.batch() as fetch:
            fetch(gold.q.current_snapshot())
            fetch(gold.q.skill_ranking(sid))
    assert cursor.execute.call_count == 5
    gold._cache.clear()
