"""`social_scraper.dashboard`: the snapshot it builds, the routes it answers, and the
server it runs -- on a real loopback socket, since the gateway in front of it speaks
HTTP to it and nothing else."""

import http.client
import json
import threading
from dataclasses import asdict
from datetime import timedelta

import pytest
from conftest import NOW
from sqlalchemy.exc import OperationalError

from social_scraper import cli, dashboard
from social_scraper.db import schema
from social_scraper.db.repository import set_state, upsert_post
from social_scraper.runner import REPORT_FILE
from social_scraper.x.pace import STATE_PREFIX, PaceState


def post_row(external_id="p1", platform="reddit", **over):
    row = {
        "platform": platform,
        "external_id": external_id,
        "kind": "submission",
        "channel": "stocks",
        "created_at": NOW - timedelta(hours=1),
        "author_hash": "h",
        "title": "Title",
        "body": "Body",
        "url": f"https://example.invalid/{external_id}",
        "symbols": ["NVDA"],
        "score": 3,
        "num_comments": 0,
    }
    return {**row, **over}


def mention(external_id, symbol, created_at, in_universe=True, platform="reddit"):
    return {
        "platform": platform,
        "external_id": external_id,
        "symbol": symbol,
        "match_type": "cashtag",
        "in_universe": in_universe,
        "channel": "stocks",
        "created_at": created_at,
        "updated_at": created_at,
    }


# --- snippet ---------------------------------------------------------------------------


def test_snippet_joins_title_and_body_on_one_line():
    assert dashboard.snippet("Title", "line one\n\nline  two") == "Title -- line one line two"


def test_snippet_skips_missing_and_blank_parts():
    assert dashboard.snippet(None, "body") == "body"
    assert dashboard.snippet("  ", None) == ""


def test_snippet_cuts_long_text_with_an_ellipsis():
    text = dashboard.snippet(None, "x" * 50, limit=10)
    assert text == "x" * 9 + "\N{HORIZONTAL ELLIPSIS}"
    assert len(text) == 10


# --- the snapshot ----------------------------------------------------------------------


def test_platform_rows_count_posts_new_in_the_last_day_and_last_sighting(db):
    with db.begin() as conn:
        upsert_post(conn, post_row("old"), NOW - timedelta(days=3))
        upsert_post(conn, post_row("new"), NOW - timedelta(hours=2))
        upsert_post(conn, post_row("x1", platform="x"), NOW - timedelta(minutes=5))
        # Seen again today: still first seen three days ago, so not new.
        upsert_post(conn, post_row("old"), NOW - timedelta(hours=1))
    with db.connect() as conn:
        rows = dashboard.platform_rows(conn, NOW)
    assert [r["platform"] for r in rows] == ["reddit", "x"]
    reddit, x = rows
    assert (reddit["posts"], reddit["lastDay"]) == (2, 1)
    assert reddit["lastSeen"] == (NOW - timedelta(hours=1)).isoformat()
    assert (x["posts"], x["lastDay"]) == (1, 1)


def test_platform_rows_are_empty_without_posts(db):
    with db.connect() as conn:
        assert dashboard.platform_rows(conn, NOW) == []


def breaker(platform, until=None, reason=None, failures=0):
    return {
        "platform": platform,
        "blocked_until": until,
        "reason": reason,
        "consecutive_failures": failures,
        "updated_at": NOW - timedelta(hours=1),
    }


def test_platform_rows_mark_a_blocked_platform_with_its_reason(db):
    """The regression: reddit 403'd daily and the page showed only an old "last seen"."""
    with db.begin() as conn:
        upsert_post(conn, post_row("old"), NOW - timedelta(days=67))
        upsert_post(conn, post_row("x1", platform="x"), NOW - timedelta(minutes=5))
        conn.execute(
            schema.throttle_state.insert(),
            [breaker("reddit", NOW + timedelta(hours=7), "challenged: HTTP 403", 1)],
        )
    with db.connect() as conn:
        reddit, x = dashboard.platform_rows(conn, NOW)
    assert reddit["blocked"] is True
    assert reddit["blockedUntil"] == (NOW + timedelta(hours=7)).isoformat()
    assert (reddit["reason"], reddit["failures"]) == ("challenged: HTTP 403", 1)
    assert (x["blocked"], x["blockedUntil"], x["reason"], x["failures"]) == (False, None, None, 0)


def test_a_blocked_platform_names_the_pc_its_person_s_step_is_for(db, monkeypatch):
    """The owner has four PCs, each with this checkout, and was told only to run `login x`
    "in social-scraper" (2026-12-24). A block stored before the fix is named too."""
    monkeypatch.setattr("socket.gethostname", lambda: "PC-B")
    locked = "challenged: locked -- a person's step: run `login x`"
    with db.begin() as conn:
        conn.execute(
            schema.throttle_state.insert(), [breaker("x", NOW + timedelta(hours=22), locked, 2)]
        )
    with db.connect() as conn:
        reason = dashboard.breaker_states(conn, NOW)["x"]["reason"]
    assert reason == "challenged: locked -- a person's step: on PC-B, run `login x`"


def test_breaker_states_keep_a_lapsed_block_that_last_failed_as_unblocked(db):
    with db.begin() as conn:
        conn.execute(
            schema.throttle_state.insert(),
            [
                breaker("reddit", NOW - timedelta(minutes=1), "challenged: HTTP 403", 2),
                breaker("bluesky"),  # healthy: no block, no failures
                breaker("x", NOW - timedelta(days=1)),  # lapsed and since recovered
            ],
        )
    with db.connect() as conn:
        states = dashboard.breaker_states(conn, NOW)
    assert states == {
        "reddit": {
            "blocked": False,
            "owed": False,
            "blockedUntil": (NOW - timedelta(minutes=1)).isoformat(),
            "reason": "challenged: HTTP 403",
            "failures": 2,
        }
    }


def test_a_step_still_owed_blocks_after_its_cooldown(db):
    owed = "challenged: locked -- a person's step: run `login x`"
    with db.begin() as conn:
        conn.execute(
            schema.throttle_state.insert(), [breaker("x", NOW - timedelta(days=3), owed, 1)]
        )
    with db.connect() as conn:
        x = dashboard.breaker_states(conn, NOW)["x"]
    assert x["blocked"] and x["owed"]


def test_the_snapshot_says_how_the_x_account_stands(db, tmp_path):
    state = PaceState(since=NOW.isoformat(), ceiling=15, login_at=NOW.isoformat(), loads=4)
    with db.begin() as conn:
        upsert_post(conn, post_row("a"), NOW)
        upsert_post(conn, post_row("b", platform="x"), NOW)
        set_state(conn, STATE_PREFIX + "x", json.dumps(asdict(state)), NOW)
    rows = {r["platform"]: r for r in dashboard.snapshot(db, tmp_path, NOW)["platforms"]}
    assert rows["reddit"]["note"] is None
    assert "4 loaded since your last login" in rows["x"]["note"]
    assert "p.note" in dashboard.PAGE and "p.owed" in dashboard.PAGE


def test_a_block_ending_exactly_now_is_over(db):
    with db.begin() as conn:
        conn.execute(schema.throttle_state.insert(), [breaker("reddit", NOW, "r", 1)])
    with db.connect() as conn:
        assert dashboard.breaker_states(conn, NOW)["reddit"]["blocked"] is False


def test_platform_rows_list_a_blocked_platform_with_no_posts(db):
    with db.begin() as conn:
        upsert_post(conn, post_row("a"), NOW - timedelta(hours=1))
        conn.execute(
            schema.throttle_state.insert(),
            [breaker("bluesky", NOW + timedelta(hours=1), "rate limited", 3)],
        )
    with db.connect() as conn:
        rows = dashboard.platform_rows(conn, NOW)
    assert [r["platform"] for r in rows] == ["bluesky", "reddit"]
    assert rows[0]["blocked"] is True
    assert (rows[0]["posts"], rows[0]["lastDay"], rows[0]["lastSeen"]) == (0, 0, None)


def test_page_draws_a_status_column_and_a_blocked_banner():
    assert '["status"]' in dashboard.PAGE
    assert 'id="blocked"' in dashboard.PAGE


def test_recent_posts_are_newest_first_and_carry_no_author(db):
    with db.begin() as conn:
        upsert_post(conn, post_row("a"), NOW - timedelta(hours=3))
        upsert_post(conn, post_row("b", platform="x", score=None, likes=7), NOW)
    with db.connect() as conn:
        recent = dashboard.recent_posts(conn, limit=1)
    assert len(recent) == 1
    (only,) = recent
    assert only["platform"] == "x"
    assert only["score"] == 7  # an X post has likes, not a score
    assert only["symbols"] == ["NVDA"]
    assert only["text"] == "Title -- Body"
    assert "author_hash" not in only and "raw" not in only


def test_snapshot_gathers_tables_trending_and_the_last_run(db, tmp_path):
    with db.begin() as conn:
        upsert_post(conn, post_row("a"), NOW - timedelta(hours=1))
        conn.execute(
            schema.mentions.insert(),
            [
                mention("a", "NVDA", NOW - timedelta(hours=1)),
                mention("b", "NVDA", NOW - timedelta(hours=2)),
                mention("c", "AMD", NOW - timedelta(hours=2)),
                mention("d", "OLD", NOW - timedelta(days=2)),
                mention("e", "NOPE", NOW - timedelta(hours=1), in_universe=False),
            ],
        )
    (tmp_path / REPORT_FILE).write_text(
        json.dumps({"started_at": "s", "finished_at": "f", "errors": []}), encoding="utf-8"
    )
    snap = dashboard.snapshot(db, tmp_path, NOW)
    assert snap["generatedAt"] == NOW.isoformat()
    assert snap["tables"]["posts"] == 1
    assert snap["tables"]["mentions"] == 5
    assert snap["trending"] == [{"symbol": "NVDA", "posts": 2}, {"symbol": "AMD", "posts": 1}]
    assert snap["lastRun"]["ok"] is True
    assert json.loads(json.dumps(snap)) == snap  # what the route serialises


# --- the run report --------------------------------------------------------------------


def test_read_run_report_is_none_when_missing(tmp_path):
    assert dashboard.read_run_report(tmp_path) is None


@pytest.mark.parametrize("content", ["{not json", "[1, 2]"])
def test_read_run_report_is_none_when_unreadable(tmp_path, content):
    (tmp_path / REPORT_FILE).write_text(content, encoding="utf-8")
    assert dashboard.read_run_report(tmp_path) is None


def test_run_summary_of_a_failed_run():
    summary = dashboard.run_summary(
        {
            "started_at": "a",
            "finished_at": "b",
            "errors": ["x: boom"],
            "timeouts": ["reddit: slow"],
            "offline": None,
            "lake_down_since": "2026-09-28T10:00",
            "platforms": {"reddit": {"posts": 3}},
        }
    )
    assert summary == {
        "startedAt": "a",
        "finishedAt": "b",
        "ok": False,
        "errors": ["x: boom"],
        "timeouts": ["reddit: slow"],
        "offline": None,
        "lakeDownSince": "2026-09-28T10:00",
        "platforms": {"reddit": {"posts": 3}},
    }


def test_the_last_run_card_names_the_pc_its_error_s_person_s_step_is_for(monkeypatch):
    """QA of #243 (2026-12-25): the Platforms table named the PC, and the card above it
    still told the owner only to run `login x`, as an error of the run that hit the lock."""
    monkeypatch.setattr("socket.gethostname", lambda: "PC-B")
    locked = "x: challenged: locked -- a person's step: run `login x`"
    summary = dashboard.run_summary({"errors": [locked, "reddit: boom"]})
    assert summary["errors"] == [
        "x: challenged: locked -- a person's step: on PC-B, run `login x`",
        "reddit: boom",
    ]


def test_run_summary_tolerates_a_sparse_report_and_none():
    assert dashboard.run_summary(None) is None
    summary = dashboard.run_summary({})
    assert summary["ok"] is True
    assert summary["errors"] == [] and summary["platforms"] == {}


# --- routes ----------------------------------------------------------------------------


def test_root_serves_the_page():
    status, content_type, body = dashboard.respond("/", lambda: pytest.fail("no snapshot"))
    assert status == 200 and content_type.startswith("text/html")
    assert b"/api/snapshot" in body


def test_snapshot_route_serves_json_and_ignores_the_query():
    status, content_type, body = dashboard.respond("/api/snapshot?t=1", lambda: {"a": 1})
    assert (status, content_type, json.loads(body)) == (200, "application/json", {"a": 1})


def test_snapshot_route_is_503_with_the_reason_when_the_db_is_down():
    def down():
        raise OperationalError("SELECT 1", {}, Exception("connection refused"))

    status, _, body = dashboard.respond("/api/snapshot", down)
    assert status == 503
    assert json.loads(body)["error"].startswith("database unavailable: ")
    assert "connection refused" in json.loads(body)["error"]


def test_unknown_route_is_404():
    assert dashboard.respond("/nope", dict)[0] == 404


# --- the engine and the server ---------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "connect_args"),
    [
        ("postgresql+psycopg://u:p@127.0.0.1:1/db", {"connect_timeout": 5}),
        ("sqlite://", {}),
    ],
)
def test_dashboard_engine_bounds_only_a_postgres_connect(monkeypatch, url, connect_args):
    seen = {}
    monkeypatch.setattr(dashboard, "create_engine", lambda u, **kw: seen.update(kw) or u)
    assert dashboard.dashboard_engine(url) == url
    assert seen == {"pool_pre_ping": True, "connect_args": connect_args}
    assert dashboard.CONNECT_TIMEOUT == 5


def test_server_answers_over_http(engine, tmp_path):
    with engine.begin() as conn:
        upsert_post(conn, post_row("a"), NOW)
    handler = dashboard.make_handler(lambda: dashboard.snapshot(engine, tmp_path, NOW))
    server = dashboard.ThreadingHTTPServer((dashboard.HOST, 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        conn = http.client.HTTPConnection(dashboard.HOST, server.server_address[1], timeout=5)
        conn.request("GET", "/api/snapshot")
        response = conn.getresponse()
        assert response.status == 200
        assert response.getheader("Cache-Control") == "no-store"
        assert json.loads(response.read())["platforms"][0]["posts"] == 1
        conn.close()
    finally:
        server.shutdown()
        server.server_close()


class _FakeServer:
    """Stands in for `ThreadingHTTPServer`: records the bind and the calls, serves nothing."""

    def __init__(self, address, handler, *, fail=False):
        self.address, self.handler, self.fail = address, handler, fail
        self.served = self.closed = False

    def serve_forever(self):
        self.served = True
        if self.fail:
            raise KeyboardInterrupt

    def server_close(self):
        self.closed = True


def test_serve_binds_localhost_on_the_port_and_answers_snapshots(
    monkeypatch, engine, tmp_path, capsys
):
    servers = []
    monkeypatch.setattr(
        dashboard,
        "ThreadingHTTPServer",
        lambda address, handler: servers.append(_FakeServer(address, handler)) or servers[-1],
    )
    dashboard.serve(engine, tmp_path, 5555)
    (server,) = servers
    assert server.address == (dashboard.HOST, 5555)
    assert server.served and server.closed
    assert "http://127.0.0.1:5555/" in capsys.readouterr().out
    status, _, body = dashboard.respond("/api/snapshot", _take_from(server.handler))
    assert status == 200
    assert json.loads(body)["platforms"] == []


def test_serve_closes_the_socket_when_serving_stops(monkeypatch, engine, tmp_path):
    servers = []
    monkeypatch.setattr(
        dashboard,
        "ThreadingHTTPServer",
        lambda address, handler: (
            servers.append(_FakeServer(address, handler, fail=True)) or servers[-1]
        ),
    )
    with pytest.raises(KeyboardInterrupt):
        dashboard.serve(engine, tmp_path, 5555)
    assert servers[0].closed


def _take_from(handler):
    """The snapshot callable a `make_handler` class closes over."""
    (cell,) = handler.do_GET.__closure__
    return cell.cell_contents


# --- the CLI ---------------------------------------------------------------------------


def test_cli_dashboard_defaults_to_the_registered_app_port():
    assert cli.build_parser().parse_args(["dashboard"]).port == cli.DASHBOARD_PORT
    assert cli.build_parser().parse_args(["dashboard", "--port", "5555"]).port == 5555


def test_cli_dashboard_serves_on_the_given_port(monkeypatch, tmp_path):
    served = {}
    monkeypatch.setattr(
        cli.dashboard,
        "serve",
        lambda engine, logs_dir, port: served.update(engine=engine, port=port),
    )
    monkeypatch.setattr(cli, "Settings", lambda: _settings(tmp_path))
    assert cli.main(["dashboard", "--port", "5555"]) == 0
    assert served["port"] == 5555
    assert served["engine"].dialect.name == "sqlite"


def _settings(tmp_path):
    from conftest import IsolatedSettings

    return IsolatedSettings(database_url="sqlite://", logs_dir=tmp_path)
