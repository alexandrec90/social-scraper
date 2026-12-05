"""The dashboard served over real HTTP: the end-to-end and performance tests
`.claude/rules/dashboards.md` asks of every dashboard devkit's gateway serves.

Both run in the default suite: the server is the real `make_handler` on a real
`ThreadingHTTPServer`, over the in-memory SQLite `engine` fixture, so nothing here needs
the stack or this workstation.
"""

from __future__ import annotations

import http.client
import json
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from conftest import NOW
from sqlalchemy.exc import OperationalError

from social_scraper import dashboard
from social_scraper.db.repository import upsert_post

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts" / "hooks"))
# Vendored stdlib module, importable only by the path set above, and outside mypy's
# scope by pyproject's `exclude`, so mypy cannot resolve it from here.
import dashboard_tests  # type: ignore[import-not-found]  # outside mypy  # noqa: E402 - path set above

# Enough rows that a snapshot does real work, few enough for the default suite.
SEEDED_POSTS = 300


def _post(n: int) -> dict[str, Any]:
    return {
        "platform": ("reddit", "x", "stocktwits")[n % 3],
        "external_id": f"p{n}",
        "kind": "submission",
        "channel": "stocks",
        "created_at": NOW - timedelta(minutes=n),
        "author_hash": "h",
        "title": f"Title {n}",
        "body": "Body",
        "url": f"https://example.invalid/{n}",
        "symbols": ["NVDA"],
        "score": n % 7,
        "num_comments": 0,
    }


@contextmanager
def served(take: Callable[[], dict[str, Any]]) -> Iterator[str]:
    """The real handler on a real server on a free port; yields its base URL."""
    server = dashboard.ThreadingHTTPServer((dashboard.HOST, 0), dashboard.make_handler(take))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://{dashboard.HOST}:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def get(base: str, path: str) -> tuple[int, str, bytes]:
    conn = http.client.HTTPConnection(dashboard.HOST, int(base.rsplit(":", 1)[1]), timeout=10)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, response.getheader("Content-Type") or "", response.read()
    finally:
        conn.close()


# --- end to end ------------------------------------------------------------------------


@pytest.mark.dashboard_e2e
def test_the_page_and_the_data_it_fetches_are_served(engine, tmp_path):
    with engine.begin() as conn:
        for n in range(3):
            upsert_post(conn, _post(n), NOW)
    with served(lambda: dashboard.snapshot(engine, tmp_path, NOW)) as base:
        status, content_type, page = get(base, "/")
        assert status == 200 and content_type.startswith("text/html")
        assert b"/api/snapshot" in page  # the request the page makes
        status, content_type, body = get(base, "/api/snapshot")
    assert status == 200 and content_type == "application/json"
    data = json.loads(body)
    assert sum(row["posts"] for row in data["platforms"]) == 3
    assert sorted(post["text"] for post in data["recent"]) == [
        f"Title {n} -- Body" for n in range(3)
    ]


@pytest.mark.dashboard_e2e
def test_a_page_opened_before_the_data_is_ready_still_loads(tmp_path):
    def down() -> dict[str, Any]:
        raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    with served(down) as base:
        page_status, _, page = get(base, "/")
        data_status, _, body = get(base, "/api/snapshot")
    assert page_status == 200 and b"<title>Social Scraper</title>" in page
    assert data_status == 503
    assert json.loads(body)["error"].startswith("database unavailable: ")


# --- performance -----------------------------------------------------------------------


@pytest.mark.dashboard_perf
def test_the_page_answers_within_budget_while_a_snapshot_is_still_running(tmp_path):
    started, release = threading.Event(), threading.Event()

    def blocking() -> dict[str, Any]:
        started.set()
        release.wait(timeout=30)
        return {}

    budget = dashboard_tests.budget_seconds(REPO_ROOT)
    with served(blocking) as base:
        pending = threading.Thread(target=get, args=(base, "/api/snapshot"), daemon=True)
        pending.start()
        try:
            assert started.wait(timeout=10), "the snapshot request never reached the handler"
            assert dashboard_tests.too_slow(base + "/", budget) == ""
        finally:
            release.set()
            pending.join(timeout=10)


@pytest.mark.dashboard_perf
def test_every_request_a_page_load_makes_answers_within_budget(engine, tmp_path):
    with engine.begin() as conn:
        for n in range(SEEDED_POSTS):
            upsert_post(conn, _post(n), NOW)
    budget = dashboard_tests.budget_seconds(REPO_ROOT)
    with served(lambda: dashboard.snapshot(engine, tmp_path, NOW)) as base:
        for path in ("/", "/api/snapshot"):
            assert dashboard_tests.too_slow(base + path, budget) == ""
