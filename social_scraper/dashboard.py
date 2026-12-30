"""`social-scraper dashboard --port N`: a read-only page of what the scraper has collected.

Served on 127.0.0.1 only, by the standard library's HTTP server. devkit's dashboard
gateway (`devkit.dashboards` in devkit's `projects.toml`) runs this command on a free
port when the page is first requested and stops it after it sits idle, so nothing here
manages its own lifetime.

`/` is one static page that polls `/api/snapshot`, a JSON summary built per request:
posts per platform (total, last 24 h, last seen, and whether the circuit breaker in
`throttle_state` has it blocked, and why), mentions-ranked trending symbols, the
operational tables' row counts, the newest posts, and the last scrape's report
(`logs/scrape-run.json`). A database that cannot be reached answers 503 with the reason,
and the page says so, rather than the request hanging: the engine here waits
`CONNECT_TIMEOUT` seconds, not `repository.make_engine`'s patience, which suits a
scheduled scrape and not someone looking at a page.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from sqlalchemy import case, create_engine, func, select
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from social_scraper.db import repository, schema
from social_scraper.models import X, as_utc
from social_scraper.runner import REPORT_FILE
from social_scraper.throttle import PERSON_STEP, name_pc
from social_scraper.x.pace import describe, read_state

log = logging.getLogger(__name__)

HOST = "127.0.0.1"
CONNECT_TIMEOUT = 5
RECENT_LIMIT = 25
TRENDING_LIMIT = 20
SNIPPET_CHARS = 280
REFRESH_SECONDS = 60


def dashboard_engine(url: str) -> Engine:
    """An engine that fails fast when the database is down (module docstring)."""
    connect_args = {"connect_timeout": CONNECT_TIMEOUT} if url.startswith("postgresql") else {}
    return create_engine(url, pool_pre_ping=True, connect_args=connect_args)


def _iso(value: datetime | None) -> str | None:
    return as_utc(value).isoformat() if value is not None else None


def snippet(title: str | None, body: str | None, limit: int = SNIPPET_CHARS) -> str:
    """The post's title and body as one line, cut at `limit` characters."""
    text = " -- ".join(part.strip() for part in (title, body) if part and part.strip())
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "\N{HORIZONTAL ELLIPSIS}"


def breaker_states(conn: Connection, now: datetime) -> dict[str, dict[str, Any]]:
    """Per platform the circuit breaker has tripped on: whether it is blocked right now,
    until when, why, and how many failures in a row.

    A platform that failed but whose block has run out is still listed, unblocked: it is
    due a retry, and the last one failed. One with no failures and no block is not. One
    waiting on a person's step is `owed`, and blocked until it is taken, whatever its
    cooldown says (`throttle.Throttle.check`).
    """
    t = schema.throttle_state
    found: dict[str, dict[str, Any]] = {}
    for r in conn.execute(select(t)):
        until = as_utc(r.blocked_until) if r.blocked_until is not None else None
        owed = PERSON_STEP in (r.reason or "")
        blocked = owed or (until is not None and until > now)
        if not blocked and not r.consecutive_failures:
            continue
        found[r.platform] = {
            "blocked": blocked,
            "owed": owed,
            "blockedUntil": _iso(until),
            "reason": name_pc(r.reason) if r.reason else r.reason,
            "failures": int(r.consecutive_failures or 0),
        }
    return found


def platform_rows(conn: Connection, now: datetime) -> list[dict[str, Any]]:
    """Per platform: posts held, posts first seen in the last 24 h, the newest sighting,
    and the circuit breaker's state (`breaker_states`), so a platform that stopped
    collecting says why instead of showing only an old "last seen". A platform with a
    tripped breaker and no posts yet gets a row of its own."""
    t = schema.posts
    since = now - timedelta(days=1)
    day = func.sum(case((t.c.first_seen_at >= since, 1), else_=0))
    rows = conn.execute(
        select(
            t.c.platform,
            func.count().label("posts"),
            day.label("last_day"),
            func.max(t.c.last_seen_at).label("last_seen"),
        )
        .group_by(t.c.platform)
        .order_by(t.c.platform)
    )
    breakers = breaker_states(conn, now)
    found = {
        r.platform: {
            "platform": r.platform,
            "posts": int(r.posts),
            "lastDay": int(r.last_day or 0),
            "lastSeen": _iso(r.last_seen),
        }
        for r in rows
    }
    for platform in breakers.keys() - found.keys():
        found[platform] = {"platform": platform, "posts": 0, "lastDay": 0, "lastSeen": None}
    idle = {"blocked": False, "owed": False, "blockedUntil": None, "reason": None, "failures": 0}
    return [{**found[p], **breakers.get(p, idle)} for p in sorted(found)]


def recent_posts(conn: Connection, limit: int = RECENT_LIMIT) -> list[dict[str, Any]]:
    """The newest posts by first sighting, without author or raw payload."""
    t = schema.posts
    rows = conn.execute(
        select(
            t.c.platform,
            t.c.channel,
            t.c.created_at,
            t.c.first_seen_at,
            t.c.title,
            t.c.body,
            t.c.url,
            t.c.symbols,
            t.c.score,
            t.c.likes,
        )
        .order_by(t.c.first_seen_at.desc(), t.c.id.desc())
        .limit(limit)
    )
    return [
        {
            "platform": r.platform,
            "channel": r.channel,
            "createdAt": _iso(r.created_at),
            "firstSeen": _iso(r.first_seen_at),
            "text": snippet(r.title, r.body),
            "url": r.url,
            "symbols": list(r.symbols or []),
            "score": r.score if r.score is not None else r.likes,
        }
        for r in rows
    ]


def read_run_report(logs_dir: Path) -> dict[str, Any] | None:
    """The last scrape's report, or None when there is none or it does not parse."""
    try:
        report = json.loads((logs_dir / REPORT_FILE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return report if isinstance(report, dict) else None


def run_summary(report: dict[str, Any] | None) -> dict[str, Any] | None:
    """The part of a scrape report the page shows."""
    if report is None:
        return None
    return {
        "startedAt": report.get("started_at"),
        "finishedAt": report.get("finished_at"),
        "ok": not report.get("errors"),
        "errors": [name_pc(e) for e in report.get("errors") or []],
        "timeouts": list(report.get("timeouts") or []),
        "offline": report.get("offline"),
        "lakeDownSince": report.get("lake_down_since"),
        "platforms": report.get("platforms") or {},
    }


def snapshot(engine: Engine, logs_dir: Path, now: datetime) -> dict[str, Any]:
    """Everything `/api/snapshot` answers. Raises `SQLAlchemyError` when the db does."""
    with engine.connect() as conn:
        trending = repository.trending_symbols(conn, now - timedelta(days=1), TRENDING_LIMIT)
        body: dict[str, Any] = {
            "generatedAt": now.isoformat(),
            "platforms": platform_rows(conn, now),
            "tables": repository.table_counts(conn),
            "trending": [{"symbol": s, "posts": n} for s, n in trending],
            "recent": recent_posts(conn),
        }
    account = read_state(engine, X)
    for row in body["platforms"]:
        # The scrape keeps these counts as it loads; nothing is worked out here.
        row["note"] = describe(account, now) if account and row["platform"] == X else None
    body["lastRun"] = run_summary(read_run_report(logs_dir))
    return body


Snapshot = Callable[[], dict[str, Any]]


def respond(path: str, take: Snapshot) -> tuple[int, str, bytes]:
    """`(status, content type, body)` for a GET of `path`. Pure but for `take`."""
    route = path.split("?", 1)[0]
    if route == "/":
        return 200, "text/html; charset=utf-8", PAGE.encode()
    if route == "/api/snapshot":
        try:
            payload, status = take(), 200
        except SQLAlchemyError as exc:
            reason = str(exc).splitlines()[0] if str(exc) else type(exc).__name__
            payload, status = {"error": f"database unavailable: {reason}"}, 503
        return status, "application/json", json.dumps(payload).encode()
    return 404, "text/plain; charset=utf-8", b"not found\n"


def make_handler(take: Snapshot) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            status, content_type, body = respond(self.path, take)
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            log.debug("%s %s", self.address_string(), format % args)

    return Handler


def serve(engine: Engine, logs_dir: Path, port: int) -> None:
    """Serve until killed: the gateway stops this process when the page goes idle."""

    def take() -> dict[str, Any]:
        return snapshot(engine, logs_dir, datetime.now(UTC))

    server = ThreadingHTTPServer((HOST, port), make_handler(take))
    print(f"dashboard on http://{HOST}:{port}/", flush=True)
    try:
        server.serve_forever()
    finally:
        server.server_close()


PAGE = (
    """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Social Scraper</title>
<style>
:root{color-scheme:light dark;--fg:#1d1d1f;--muted:#6e6e73;--bg:#fafafa;--card:#fff;
--line:#e3e3e6;--ok:#1a7f37;--bad:#c62828;--warn:#9a6700}
@media (prefers-color-scheme:dark){:root{--fg:#e8e8ea;--muted:#9a9aa0;--bg:#141416;
--card:#1c1c1f;--line:#2e2e33;--ok:#3fb950;--bad:#f85149;--warn:#d29922}}
*{box-sizing:border-box}body{margin:0;font:14px/1.45 system-ui,sans-serif;color:var(--fg);
background:var(--bg)}main{max-width:1200px;margin:0 auto;padding:24px}
h1{font-size:20px;margin:0 0 4px}h2{font-size:13px;text-transform:uppercase;
letter-spacing:.06em;color:var(--muted);margin:0 0 10px}
.sub{color:var(--muted);margin-bottom:20px}
.grid{display:grid;gap:16px;grid-template-columns:repeat(auto-fit,minmax(320px,1fr))}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px}
.wide{grid-column:1/-1}table{width:100%;border-collapse:collapse}
td,th{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);vertical-align:top}
th{color:var(--muted);font-weight:500}td.n,th.n{text-align:right;font-variant-numeric:tabular-nums}
.ok{color:var(--ok)}.bad{color:var(--bad)}.warn{color:var(--warn)}
.tags span{display:inline-block;padding:2px 8px;margin:2px;border:1px solid var(--line);
border-radius:999px;font-variant-numeric:tabular-nums}
.post{color:var(--fg);text-decoration:none}.post:hover{text-decoration:underline}
.banner{padding:12px 16px;border-radius:10px;margin-bottom:16px;border:1px solid var(--bad);
color:var(--bad);display:none}
</style></head><body><main>
<h1>Social Scraper</h1>
<div class="sub" id="sub">loading...</div>
<div class="banner" id="banner"></div>
<div class="banner" id="blocked"></div>
<div class="grid">
<section class="card"><h2>Last scrape</h2><div id="run"></div></section>
<section class="card"><h2>Tables</h2><table id="tables"></table></section>
<section class="card wide"><h2>Platforms</h2><table id="platforms"></table></section>
<section class="card wide"><h2>Trending symbols, 24 h</h2><div class="tags" id="trending">
</div></section>
<section class="card wide"><h2>Newest posts</h2><table id="recent"></table></section>
</div></main>
<script>
const REFRESH_MS = """
    + str(REFRESH_SECONDS * 1000)
    + """;
const $ = (id) => document.getElementById(id);
function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text !== undefined && text !== null) e.textContent = String(text);
  if (cls) e.className = cls;
  return e;
}
function ago(iso) {
  if (!iso) return "never";
  const s = Math.max(0, (Date.now() - new Date(iso).getTime()) / 1000);
  if (s < 90) return Math.round(s) + " s ago";
  if (s < 5400) return Math.round(s / 60) + " min ago";
  if (s < 172800) return Math.round(s / 3600) + " h ago";
  return Math.round(s / 86400) + " d ago";
}
function rows(table, head, body) {
  table.replaceChildren();
  const tr = el("tr");
  head.forEach(([label, cls]) => tr.append(el("th", label, cls)));
  table.append(tr);
  body.forEach((cells) => {
    const r = el("tr");
    cells.forEach((c) => r.append(c instanceof Node ? wrap(c) : el("td", c[0], c[1])));
    table.append(r);
  });
}
function wrap(node) { const td = el("td"); td.append(node); return td; }
const num = (n) => [Number(n).toLocaleString(), "n"];
function until(iso) {
  const s = Math.max(0, (new Date(iso).getTime() - Date.now()) / 1000);
  if (s < 5400) return "for " + Math.round(s / 60) + " min";
  return "for " + Math.round(s / 3600) + " h";
}
function status(p) {
  const why = p.reason ? ": " + p.reason : "";
  if (p.owed) return ["BLOCKED until you act" + why, "bad"];
  if (p.blocked) return ["BLOCKED " + until(p.blockedUntil) + why, "bad"];
  if (p.failures) return ["failing (" + p.failures + " in a row)" + why, "warn"];
  return ["ok", "ok"];
}
function statusCell(p) {
  const cell = el("div");
  cell.append(el("div", ...status(p)));
  if (p.note) cell.append(el("div", p.note));
  return cell;
}
function render(d) {
  $("sub").textContent = "updated " + new Date(d.generatedAt).toLocaleString();
  const run = $("run"); run.replaceChildren();
  if (!d.lastRun) run.append(el("div", "no scrape report yet"));
  else {
    const r = d.lastRun;
    run.append(el("div", r.ok ? "ok" : "FAILED", r.ok ? "ok" : "bad"));
    run.append(el("div", "finished " + ago(r.finishedAt)));
    if (r.offline) run.append(el("div", "offline: " + r.offline, "warn"));
    if (r.lakeDownSince) run.append(el("div", "lake down since " + r.lakeDownSince, "warn"));
    r.timeouts.forEach((t) => run.append(el("div", "timed out: " + t, "warn")));
    r.errors.slice(0, 5).forEach((e) => run.append(el("div", e, "bad")));
  }
  rows($("tables"), [["table"], ["rows", "n"]],
    Object.entries(d.tables).map(([k, v]) => [[k], num(v)]));
  rows($("platforms"),
    [["platform"], ["posts", "n"], ["new, 24 h", "n"], ["last seen"], ["status"]],
    d.platforms.map((p) => [[p.platform], num(p.posts), num(p.lastDay), [ago(p.lastSeen)],
      statusCell(p)]));
  const blocked = d.platforms.filter((p) => p.blocked).map((p) => p.platform);
  $("blocked").textContent = blocked.length ? "blocked: " + blocked.join(", ") : "";
  $("blocked").style.display = blocked.length ? "block" : "none";
  const tags = $("trending"); tags.replaceChildren();
  if (!d.trending.length) tags.append(el("span", "none"));
  d.trending.forEach((t) => tags.append(el("span", t.symbol + " " + t.posts)));
  rows($("recent"), [["seen"], ["platform"], ["channel"], ["symbols"], ["post"]],
    d.recent.map((p) => {
      const link = el(p.url ? "a" : "span", p.text || "(no text)", "post");
      if (p.url) { link.href = p.url; link.target = "_blank"; link.rel = "noopener"; }
      return [[ago(p.firstSeen)], [p.platform], [p.channel], [p.symbols.join(" ")], link];
    }));
}
async function refresh() {
  try {
    const res = await fetch("/api/snapshot", {cache: "no-store"});
    const body = await res.json();
    if (!res.ok) throw new Error(body.error || res.status);
    $("banner").style.display = "none";
    render(body);
  } catch (e) {
    $("banner").textContent = String(e.message || e);
    $("banner").style.display = "block";
  }
}
refresh();
setInterval(refresh, REFRESH_MS);
</script></body></html>
"""
)
