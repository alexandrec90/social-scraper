"""One scrape cycle across platforms, and the loop that repeats it.

A cycle: prepare each enabled domain (`DOMAINS`: the stock symbol universe; the sports
league list, Wikidata refresh and matcher), crawl each platform in its own browser
profile (or API client) -- the stock domain, then sports, under one per-platform
throttle -- export to the lake, and write `logs/scrape-run.json` -- on failure as on
success, overwritten each run -- with everything needed to diagnose it. The terminal
gets a status line and that path (CLAUDE.md, "Failure artifacts").

Platforms are crawled side by side, `CRAWL_WORKERS` at a time, each in its own thread.
Every platform already has its own profile, throttle and breaker, so this changes no
platform's pace; what it changes is that a cycle lasts as long as its slowest platform
rather than all of them added up, which seven platforms needed: Reddit and X alone
filled 20-25 minutes of a 30-minute cycle (`CYCLE_DEADLINE_SHARE`).

One platform or domain failing never stops another, and a failed export never fails
the cycle: the lake degrades, it does not block.

Conditions of the machine rather than the scraper fail the scrape only once they last:
a crawl timing out (`judge_timeouts`), the bucket refusing writes (`judge_lake`), and the
machine having no network at all (`offline_verdict`, `judge_offline`).
"""

from __future__ import annotations

import json
import logging
import secrets
import threading
import time
from collections import Counter
from collections.abc import Callable, Collection, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import TimeoutError as PlaywrightTimeout
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from social_scraper.apiclient import ApiClient
from social_scraper.bluesky import live as bluesky_live
from social_scraper.browser import TIMED_OUT, PlaywrightBrowser
from social_scraper.config import SPORTS, STOCKS, Settings
from social_scraper.db.throttle_store import REQUEST_LOG_RETENTION_DAYS, DbThrottleStore
from social_scraper.export import export_to_lake
from social_scraper import launch
from social_scraper.fetch import Browser, LaunchTimedOut, PageResult
from social_scraper.models import (
    BLUESKY,
    POLYMARKET,
    REDDIT,
    SPORTS_PLATFORMS,
    STOCK_PLATFORMS,
    STOCKTWITS,
    TRADINGVIEW,
    X,
    X_PUBLIC,
)
from social_scraper.pipeline import Ingestor
from social_scraper.polymarket import cycle as polymarket_cycle
from social_scraper.reddit.scraper import RedditOptions, RedditScraper
from social_scraper.sports import cycle as sports_cycle
from social_scraper.sports.cycle import PolicyFor, SportsContext
from social_scraper.sports.leagues import LeagueConfigError
from social_scraper.stocktwits import scraper as stocktwits_scraper
from social_scraper.symbols.universe import Universe, load_universe
from social_scraper.throttle import RATE_LIMITED, Policy, Throttle, ThrottleStop
from social_scraper.tradingview import scraper as tradingview_scraper
from social_scraper.x import accounts
from social_scraper.x import pace as x_pace
from social_scraper.x.scraper import XPlan, XScraper

log = logging.getLogger(__name__)

# X's two crawls: with the account, and signed out (`models.X_PUBLIC`).
X_CRAWLS = (X, X_PUBLIC)

REPORT_FILE = "scrape-run.json"
# Timing jitter only; SystemRandom because nothing here needs a reproducible sequence.
_JITTER = secrets.SystemRandom()
BrowserFactory = Callable[[str], AbstractContextManager[Browser]]
# The share of a scheduled cycle in which a page load may start (`cycle_deadline`). The
# rest is the tail -- the load in flight, closing Chrome, the export -- so the run ends
# before the scheduler's next fire, which it skips while one is still going. The start
# jitter, Reddit and X fill 20-25 minutes of a 30-minute cycle, so under load they did
# not fit: 2026-10-07, a 29-minute run, and the second skipped fire that day.
CYCLE_DEADLINE_SHARE = 0.75
# The share of a scheduled cycle by which the export stops (`export_deadline`); what is
# left over waits for the next run (`export.py`). The rest -- one partition write in
# flight, the report, the process exiting -- fits in the last 10%. 2026-10-07: a
# backfill held the lake's locks and the 20:30 export ran until the wrapper's 55-minute
# timeout ended it, with the 21:00 fire skipped behind it.
EXPORT_DEADLINE_SHARE = 0.9
# The share of a scheduled cycle at which a `scrape` still going is ended (`hard_deadline`,
# `watchdog.Watchdog`): the two deadlines above are checked between steps, and a step
# blocked on a frozen database never comes back to check one. 2026-10-09: Docker's VM
# froze from 19:05 to 19:32 UTC, and the 19:00 run's db call ran past the 19:30 fire.
HARD_DEADLINE_SHARE = 0.95
# What a cycle ended by its hard deadline records as its timeout: no time and no count, so
# devkit files every recurrence as one ledger group.
STUCK = "cycle: still going when the next fire was due -- ended; the scheduled log has its stack"
# When devkit's scheduler fired this `scrape`, as an ISO timestamp (devkit's
# `collector_tasks.FIRED_AT`). The scrape's own start is minutes later -- the db coming
# up, `uv run` starting -- and the next fire is due one cycle after the fire, not after
# that: 2026-10-07 17:30, the scrape started at 17:35:44 (compose 3m24s, uv 2m20s under
# load), so a deadline counted from it let the run reach past the 18:00 fire.
FIRED_AT_ENV = "DEVKIT_FIRED_AT"
# When devkit's fire will end this `scrape`, as an ISO timestamp (devkit's
# `collector_tasks.ENDS_AT`): its bound is the cycle less its own margin, counted from the
# fire, and fell *before* `HARD_DEADLINE_SHARE` -- 2026-12-12 00:00 (devkit abc89941) the
# fire ended the run at 00:28:01, the watchdog was due at 00:28:30, and the log held not
# one line of where it was stuck. The watchdog fires `ENDS_GRACE` before it instead,
# whichever is earlier (`before_devkit_ends`): room to print the stacks and the report.
ENDS_AT_ENV = "DEVKIT_ENDS_AT"
ENDS_GRACE = timedelta(seconds=30)
# A crawl that timed out -- a page load past `NAV_TIMEOUT_MS`, Chrome slower to launch
# than Playwright's three minutes -- fails the cycle only once it has happened this many
# cycles running (`judge_timeouts`). One is the machine, not the scraper: 2026-10-08, every
# timeout landed while a person's arctic backfill had the machine loaded, each was filed
# on devkit's ledger as a failed scheduled job (2e04c832, 2795e03e), and the cycle after
# the load lifted was clean. Three in a row, an hour and a half, is something to act on.
TIMEOUT_STREAK_FAILS = 3
# How long the bucket may refuse every write (`export.ExportResult.lake_down`) before
# the scrape fails on it (`judge_lake`). Until then each run defers its export and the
# database holds the rows. The pool behind the bucket takes no writes while either of
# its two storage PCs is off, which is a night, not a fault (data-lake's
# `storage-node.py`); a day of it is a lake someone has to bring back.
LAKE_DOWN_FAILS_AFTER = timedelta(hours=24)
# Offline cycles running (`offline_verdict`) at which the held-back crawl failures become
# errors (`judge_offline`): a day of the default 30-minute `CYCLE_MINUTES`, the bound the
# lake's outage has, for the same reason -- a condition of the machine, not the scraper,
# that no code change answers. 2026-11-09 to -11-11 this PC had no network for two days
# (3703e9d6, 3a72cc5e); the four cycles that ran in it each failed the scheduled job, and
# the timeouts' three would still have failed the fourth. A cycle in which every platform
# is paused makes no load and does not count, so this is a day of trying, not of waiting.
OFFLINE_STREAK_FAILS = 48
# The error an offline streak at `OFFLINE_STREAK_FAILS` leads with: no time and no count,
# so devkit files every recurrence as one ledger group.
OFFLINE = (
    "offline: no answer from the network for a day of cycles running -- "
    "this PC's connection, not the scraper"
)
# The hosts each API platform's client may reach (`apiclient.ApiClient`).
API_HOSTS = {
    BLUESKY: frozenset({bluesky_live.HOST}),
    POLYMARKET: frozenset({polymarket_cycle.HOST}),
}


@dataclass
class RunReport:
    started_at: str
    finished_at: str | None = None
    # Keyed by platform for stocks (`reddit`, `x`), `<platform>:sports` for sports.
    platforms: dict[str, dict[str, Any]] = field(default_factory=dict)
    # Sports only: league and entity counts, the Wikidata sync, discovery.
    sports: dict[str, Any] = field(default_factory=dict)
    export: list[dict[str, Any]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    # Crawls that timed out this cycle, and how many cycles running one has.
    timeouts: list[str] = field(default_factory=list)
    timeout_streak: int = 0
    # Why the bucket took nothing this cycle, and since when (ISO) it has taken nothing.
    lake_down: str | None = None
    lake_down_since: str | None = None
    # Why this cycle reads as a machine with no network (`offline_verdict`), the crawl
    # failures that holds back from `errors`, and how many cycles running one has been.
    offline: str | None = None
    offline_errors: list[str] = field(default_factory=list)
    offline_streak: int = 0
    # The cycle's page loads the network answered, and those it gave no answer at all.
    answered_loads: int = 0
    unanswered_loads: int = 0
    # The steps only a person can take that a platform still waits on (`owed_steps`).
    owed: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors


TIMEOUT_STREAK = "timeout_streak"
OFFLINE_STREAK = "offline_streak"


def previous_streak(logs_dir: Path, key: str = TIMEOUT_STREAK) -> int:
    """The last cycle's `key` streak (`timeout_streak`, `offline_streak`), from its report;
    0 when there is none to read."""
    try:
        streak = json.loads((logs_dir / REPORT_FILE).read_text(encoding="utf-8"))[key]
    except (OSError, ValueError, KeyError, TypeError):
        return 0
    return streak if isinstance(streak, int) and streak >= 0 else 0


def judge_timeouts(report: RunReport, previous: int) -> None:
    """Count this cycle's timeouts onto `previous`, and make them errors once the streak
    reaches `TIMEOUT_STREAK_FAILS`. A cycle with none ends the streak."""
    if not report.timeouts:
        report.timeout_streak = 0
        return
    report.timeout_streak = previous + 1
    if report.timeout_streak >= TIMEOUT_STREAK_FAILS:
        running = f"timed out {report.timeout_streak} cycles running"
        report.errors.extend(f"{timeout} ({running})" for timeout in report.timeouts)


def previous_lake_down(logs_dir: Path) -> datetime | None:
    """Since when the last cycle's report says the bucket has taken nothing; None when
    it took writes, or there is no report to read."""
    try:
        since = json.loads((logs_dir / REPORT_FILE).read_text(encoding="utf-8"))["lake_down_since"]
        when = datetime.fromisoformat(since) if isinstance(since, str) else None
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return when if when is not None and when.tzinfo is not None else None


def previous_owed(logs_dir: Path) -> list[str]:
    """The person's steps the last cycle's report says are owed; none when there is no
    report to read."""
    try:
        owed = json.loads((logs_dir / REPORT_FILE).read_text(encoding="utf-8"))["owed"]
    except (OSError, ValueError, KeyError, TypeError):
        return []
    return [step for step in owed if isinstance(step, str)] if isinstance(owed, list) else []


def judge_lake(report: RunReport, previous: datetime | None, now: datetime) -> None:
    """Carry the bucket's outage on from `previous`, and fail the cycle once it has lasted
    `LAKE_DOWN_FAILS_AFTER`. A cycle that exported without it ends the outage; one that
    ran no export (`--no-export`) learned nothing, and carries `previous` on unchanged."""
    if not report.export:
        report.lake_down_since = previous.isoformat() if previous else None
        return
    if report.lake_down is None:
        report.lake_down_since = None
        return
    since = previous or now
    report.lake_down_since = since.isoformat()
    if now - since >= LAKE_DOWN_FAILS_AFTER:
        hours = (now - since).total_seconds() / 3600
        report.errors.append(
            f"export: {report.lake_down} (for {hours:.0f} h, since {since:%Y-%m-%d %H:%M}Z)"
        )


def judge_offline(report: RunReport, previous: int) -> None:
    """Count an offline cycle onto `previous`, and once the streak reaches
    `OFFLINE_STREAK_FAILS` fail it: `OFFLINE`, then the crawl failures it held back. A
    cycle the network answered ends the streak; one it answered nothing in without being
    offline -- every platform paused, a stuck cycle -- learned nothing, and carries it."""
    if report.offline is None:
        report.offline_streak = 0 if report.answered_loads else previous
        return
    report.offline_streak = previous + 1
    if report.offline_streak >= OFFLINE_STREAK_FAILS:
        report.errors.extend([OFFLINE, *report.offline_errors])


def cycle_deadline(started: datetime, cycle_minutes: float) -> datetime:
    """When the last page load of a cycle that started at `started` may start."""
    return started + timedelta(minutes=cycle_minutes * CYCLE_DEADLINE_SHARE)


def export_deadline(crawl_deadline: datetime, cycle_minutes: float) -> datetime:
    """When the export stops and defers the rest, for the cycle whose last page load may
    start at `crawl_deadline` (`cycle_deadline`): the same start, a later share."""
    later = EXPORT_DEADLINE_SHARE - CYCLE_DEADLINE_SHARE
    return crawl_deadline + timedelta(minutes=cycle_minutes * later)


def hard_deadline(started: datetime, cycle_minutes: float) -> datetime:
    """When a cycle that started at `started` is ended wherever it is (`STUCK`)."""
    return started + timedelta(minutes=cycle_minutes * HARD_DEADLINE_SHARE)


def before_devkit_ends(deadline: datetime, ends: str | None) -> datetime:
    """`deadline`, or `ENDS_GRACE` before devkit ends the run (`ENDS_AT_ENV`'s value)
    when that is earlier. A run by hand names no end, and a value that is not a
    timestamp is ignored: the cycle's own deadline still holds."""
    try:
        at = datetime.fromisoformat((ends or "").strip())
    except ValueError:
        return deadline
    at = at.replace(tzinfo=UTC) if at.tzinfo is None else at
    return min(deadline, at - ENDS_GRACE)


def stuck_report(started_at: str, now: datetime, logs_dir: Path) -> RunReport:
    """The report of a cycle its hard deadline ended: a timeout of the cycle, judged as
    any timeout is (`judge_timeouts`) -- one is the machine, three running fail it -- and
    the bucket's outage, the offline streak and the steps a person owes carried on, since
    it finished neither the export nor its crawls and may be stuck on the database."""
    report = RunReport(started_at=started_at, finished_at=now.isoformat(), timeouts=[STUCK])
    report.owed = previous_owed(logs_dir)
    judge_timeouts(report, previous_streak(logs_dir))
    judge_lake(report, previous_lake_down(logs_dir), now)
    judge_offline(report, previous_streak(logs_dir, OFFLINE_STREAK))
    return report


def cycle_start(now: datetime, fired: str | None) -> datetime:
    """When this cycle started: the scheduler's fire (`FIRED_AT_ENV`'s value) when it
    names one no later than `now`, else `now` -- a run by hand, or a value that is not a
    timestamp or is in the future, which is a clock that moved, not a fire."""
    try:
        at = datetime.fromisoformat((fired or "").strip())
    except ValueError:
        return now
    at = at.replace(tzinfo=UTC) if at.tzinfo is None else at
    return at if at <= now else now


def policy_for(settings: Settings, platform: str, deadline: datetime | None = None) -> Policy:
    """The throttle policy for `platform`: its own pace, budgets, hours and deadline,
    read from the settings named after it (`<platform>_min_delay_s`, ...), X's signed-in
    ones from `x_account_*`."""
    s = settings
    name = "x_account" if platform == X else platform
    dwell = {"dwell_s": (s.x_min_dwell_s, s.x_max_dwell_s)} if platform in X_CRAWLS else {}
    return Policy(
        **dwell,
        platform=platform,
        min_delay_s=getattr(s, f"{name}_min_delay_s"),
        max_delay_s=getattr(s, f"{name}_max_delay_s"),
        hourly_budget=getattr(s, f"{name}_hourly_budget"),
        daily_budget=getattr(s, f"{name}_daily_budget"),
        backoff_base_minutes=s.backoff_base_minutes,
        backoff_max_minutes=s.backoff_max_minutes,
        block_cooldown_hours=s.block_cooldown_hours,
        block_cooldown_max_hours=s.block_cooldown_max_hours,
        active_hours=s.hours_of(platform),
        timezone=s.scraper_timezone,
        deadline=deadline,
    )


def x_plan(settings: Settings, pages: int, signed_in: bool = True) -> XPlan:
    """`pages` searches for the account, or `pages` timelines signed out."""
    return XPlan(
        watchlist=settings.watchlist_symbols,
        queries=settings.x_queries,
        pages=pages,
        scrolls=settings.x_scrolls_per_page,
        search_share=1.0 if signed_in else 0.0,
        max_tracked=settings.x_max_tracked_accounts,
        min_followers=settings.x_min_followers,
        signed_in=signed_in,
    )


def x_pages(settings: Settings, throttle: Throttle) -> int:
    """The stock crawl's loads of the visit due now: all of them, or the larger half when
    the sports crawl after it shares the visit. At least one, for the throttle to refuse."""
    left = throttle.pace.remaining(throttle.clock()) if throttle.pace else 1
    shared = SPORTS in settings.enabled_domains and settings.sports_x_pages_per_cycle > 0
    return max(1, (left + 1) // 2 if shared else left)


def default_browser_factory(settings: Settings) -> BrowserFactory:
    def factory(platform: str) -> AbstractContextManager[Browser]:
        if platform in API_HOSTS:
            return ApiClient(API_HOSTS[platform])
        return PlaywrightBrowser(
            settings.profile_dir(platform),
            settings.browser_channel,
            settings.browser_headless,
            minimized=settings.browser_minimized,
        )

    return factory


def universe_for(settings: Settings) -> Universe:
    return load_universe(
        settings.data_dir / "symbols" / "nasdaqtraded.txt",
        settings.symbol_universe_url,
        settings.symbol_universe_max_age_hours,
        settings.extra_symbol_files,
    )


def _crawl(
    settings: Settings,
    platform: str,
    engine: Engine,
    ingestor: Ingestor,
    browser: Browser,
    policies: PolicyFor,
):
    throttle = Throttle(
        policies(settings, platform),
        DbThrottleStore(engine),
        pace=x_pace.pace_for(settings, platform, engine),
    )
    if platform == REDDIT:
        options = RedditOptions(
            max_pages=settings.reddit_max_pages,
            refresh_hours=settings.reddit_refresh_hours,
            ignore_authors=settings.ignored_reddit_authors,
            post_opens=settings.reddit_post_opens_per_cycle,
        )
        return RedditScraper(browser, throttle, ingestor, engine, options).run(settings.subreddits)
    if platform in X_CRAWLS:
        with engine.begin() as conn:
            accounts.add_seeds(conn, settings.x_seeds, datetime.now(UTC))
        plan = x_plan(settings, x_pages(settings, throttle), signed_in=platform == X)
        return XScraper(browser, throttle, ingestor, engine, plan).run()
    crawl = {
        STOCKTWITS: stocktwits_scraper.crawl,
        TRADINGVIEW: tradingview_scraper.crawl,
        BLUESKY: bluesky_live.crawl,
    }[platform]
    return crawl(settings, engine, ingestor, browser, throttle)


def run_platform(
    settings: Settings,
    platform: str,
    engine: Engine,
    ingestor: Ingestor,
    factory: BrowserFactory,
    policies: PolicyFor = policy_for,
) -> dict[str, Any]:
    """Crawl one platform; everything that goes wrong lands in the returned dict."""
    try:
        # Check before launching Chrome: a paused platform should cost nothing.
        pace = x_pace.pace_for(settings, platform, engine)
        Throttle(policies(settings, platform), DbThrottleStore(engine), pace=pace).check()
        with factory(platform) as browser:
            launch.started(engine, platform, datetime.now(UTC))
            stats = _crawl(settings, platform, engine, ingestor, browser, policies)
    except ThrottleStop as exc:
        return {"skipped": str(exc)}
    except LaunchTimedOut as exc:
        log.warning("%s: %s", platform, exc)
        return launch.timed_out(engine, platform, exc, datetime.now(UTC))
    except PlaywrightTimeout as exc:
        log.warning("%s crawl timed out: %s", platform, exc)
        return {TIMED_OUT: f"{type(exc).__name__}: {exc}"}
    except (PlaywrightError, SQLAlchemyError, OSError) as exc:
        log.exception("%s crawl failed", platform)
        return {"error": f"{type(exc).__name__}: {exc}"}
    out = asdict(stats)
    if stats.errors:
        out["error"] = "; ".join(stats.errors[:5])
    return out


def prepare_sports(settings: Settings, engine: Engine, report: RunReport) -> SportsContext | None:
    """The sports context, or None with the reason in `report` -- never raises."""
    try:
        ctx = sports_cycle.prepare(settings, engine, datetime.now(UTC))
    except LeagueConfigError as exc:
        report.errors.append(f"sports: {exc}")
        return None
    report.sports["leagues"] = len(ctx.leagues)
    report.sports["entities"] = len(ctx.matcher)
    report.sports["sync"] = asdict(ctx.sync)
    if ctx.sync.errors:
        # Wikidata down degrades freshness, not the crawl: a notice, not a failed cycle.
        report.sports["notice"] = "wikidata sync failed for some leagues; previous entities kept"
    return ctx


class LoadTally:
    """Every page load a cycle's crawls make, per platform: how many the network answered
    (any status), how many it gave no answer at all (`PageResult.no_answer`), and the
    first reason. A timeout is neither: it has a streak of its own (`judge_timeouts`).

    Counted at the transport (`wrap`), not in the crawlers, because that is where the real
    signal is: past it, a load nobody answered is `server_error: HTTP None` -- a 5xx -- to
    every crawler and the throttle alike. The crawl threads share it, so under a lock.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.answered: Counter[str] = Counter()
        self.unanswered: Counter[str] = Counter()
        self.reasons: dict[str, str] = {}

    def count(self, platform: str, result: PageResult) -> PageResult:
        with self._lock:
            if result.no_answer:
                self.unanswered[platform] += 1
                self.reasons.setdefault(platform, result.no_answer)
            elif result.status is not None:
                self.answered[platform] += 1
        return result

    def loaded(self) -> set[str]:
        """The platforms that made a load the network answered or gave no answer to."""
        with self._lock:
            return set(+self.answered) | set(+self.unanswered)

    def totals(self) -> tuple[int, int]:
        """`(answered, unanswered)` over every platform."""
        with self._lock:
            return self.answered.total(), self.unanswered.total()

    def wrap(self, factory: BrowserFactory) -> BrowserFactory:
        """`factory`, with every load of the browsers it opens counted here."""

        @contextmanager
        def counted(platform: str) -> Iterator[Browser]:
            with factory(platform) as browser:
                yield _TalliedBrowser(browser, platform, self)

        return counted


class _TalliedBrowser:
    """A `Browser` that hands each result to a `LoadTally` on its way back."""

    def __init__(self, browser: Browser, platform: str, tally: LoadTally) -> None:
        self._browser, self._platform, self._tally = browser, platform, tally

    def get_json(self, url: str) -> PageResult:
        return self._tally.count(self._platform, self._browser.get_json(url))

    def get_html(self, url: str) -> PageResult:
        return self._tally.count(self._platform, self._browser.get_html(url))

    def capture(
        self, url: str, want: Callable[[str], bool], scrolls: int, between: Callable[[], None]
    ) -> PageResult:
        result = self._browser.capture(url, want, scrolls, between)
        return self._tally.count(self._platform, result)


def _failures(result: dict[str, Any]) -> list[str]:
    """A crawl's errors: every one its stats kept, else the one `error` it ended on."""
    errors = result.get("errors")
    if isinstance(errors, list) and errors:
        return [str(e) for e in errors]
    return [str(result["error"])] if "error" in result else []


def _rate_limit(line: str) -> bool:
    """Whether a crawl's error or notice is a rate limit: `fetch.FetchFailed` spells every
    failed load `<outcome>: <detail>`."""
    return f"{RATE_LIMITED}: " in line


def _offline_shaped(result: dict[str, Any], unanswered: bool, loaded: bool) -> bool:
    """Whether one crawl's result fits a machine with no network (`offline_verdict`):
    `unanswered` when its platform's every load got no answer, `loaded` when it made any."""
    failures = _failures(result)
    if unanswered:
        # One that loaded nothing itself -- Chrome would not start, a bug -- did not fail
        # for want of a network.
        return bool(result.get("requests")) or not failures
    if not (loaded or failures):
        return True  # paused, out of hours, out of budget: it says nothing either way
    notices = [str(n) for n in result.get("notices") or []]
    limited = any(_rate_limit(line) for line in [*failures, *notices])
    return limited and all(_rate_limit(f) for f in failures)


def offline_verdict(
    results: dict[str, dict[str, Any]], tally: LoadTally
) -> tuple[str | None, frozenset[str]]:
    """Whether this cycle ran on a machine with no network: why, and the crawl labels whose
    failures that explains -- or `(None, frozenset())`.

    It does when some platform's every load got no answer (`LoadTally.unanswered`) and
    every other crawl that loaded or failed is one of those, or met a rate limit and failed
    on nothing else. The rate limit is X's: in each cycle this PC had no network
    (2026-11-09 15:30 and 16:00, 2026-11-11 09:45) X served its "Something went wrong"
    page, which `x.scraper.classify` reads as one, while every other site failed name
    resolution; in no cycle before or after did it. Any crawl the network answered without
    a rate limit, or that failed any other way, is a working network -- one site that will
    not answer is that site -- and the crawlers' own rules stand.
    """
    unanswered = {p for p, n in tally.unanswered.items() if n and not tally.answered[p]}
    if not unanswered:
        return None, frozenset()
    held: set[str] = set()
    loaded = tally.loaded()
    for label, result in results.items():
        platform = label.split(":")[0]
        if not _offline_shaped(result, platform in unanswered, platform in loaded):
            return None, frozenset()
        if _failures(result):
            held.add(label)
    names = ", ".join(sorted(unanswered))
    reasons = "; ".join(sorted({tally.reasons[p] for p in unanswered}))
    return f"no answer from the network: {names} ({reasons})", frozenset(held)


def record_results(
    report: RunReport, results: dict[str, dict[str, Any]], offline: Collection[str] = ()
) -> None:
    """Each crawl's result into `report`, its error into `errors` -- or `offline_errors`
    for a label in `offline` (`offline_verdict`) -- and its timeout into `timeouts`, keyed
    by label."""
    for label, result in results.items():
        report.platforms[label] = result
        if "error" in result:
            held = report.offline_errors if label in offline else report.errors
            held.append(f"{label}: {result['error']}")
        if TIMED_OUT in result:
            report.timeouts.append(f"{label}: {result[TIMED_OUT]}")


@dataclass(frozen=True)
class CycleParts:
    """What every platform's crawl of one cycle shares: read-only once built."""

    settings: Settings
    engine: Engine
    factory: BrowserFactory
    policies: PolicyFor
    ingestor: Ingestor | None
    sports: SportsContext | None


def crawl_platform(parts: CycleParts, platform: str) -> dict[str, dict[str, Any]]:
    """Every domain's crawl of one platform, keyed by report label. Never raises for
    what a crawl can go wrong with: each `run_platform` puts that in its result.

    X is crawled signed in and then signed out, one after the other: both rewrite the same
    accounts table, which two threads at once would deadlock on."""
    if platform == X:
        return {**_crawl_domains(parts, X), **_crawl_domains(parts, X_PUBLIC)}
    return _crawl_domains(parts, platform)


def _crawl_domains(parts: CycleParts, platform: str) -> dict[str, dict[str, Any]]:
    p = parts
    if platform == POLYMARKET:
        leagues = p.sports.leagues if p.sports is not None else None
        universe = p.ingestor.universe if p.ingestor is not None else None
        result = polymarket_cycle.run_platform(
            p.settings, p.engine, p.factory, p.policies, leagues, universe
        )
        return {POLYMARKET: result}
    results: dict[str, dict[str, Any]] = {}
    site = X if platform == X_PUBLIC else platform
    if p.ingestor is not None and site in STOCK_PLATFORMS:
        results[platform] = run_platform(
            p.settings, platform, p.engine, p.ingestor, p.factory, p.policies
        )
    if p.sports is not None and site in SPORTS_PLATFORMS:
        results[f"{platform}:{SPORTS}"] = sports_cycle.run_platform(
            p.settings, platform, p.engine, p.sports, p.factory, p.policies
        )
    return results


def crawl_all(
    parts: CycleParts, platforms: tuple[str, ...], workers: int
) -> list[dict[str, dict[str, Any]]]:
    """`crawl_platform` for each platform, `workers` at a time, results in `platforms`
    order. One worker runs them in this thread, one after another."""
    if workers <= 1 or len(platforms) <= 1:
        return [crawl_platform(parts, p) for p in platforms]
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="crawl") as pool:
        futures = [pool.submit(crawl_platform, parts, p) for p in platforms]
        return [f.result() for f in futures]


def run_cycle(
    settings: Settings,
    engine: Engine,
    platforms: tuple[str, ...] = (REDDIT, X),
    factory: BrowserFactory | None = None,
    export: bool = True,
    deadline: datetime | None = None,
) -> RunReport:
    """One cycle. No page load starts after `deadline`; the export still runs, and
    stops at `export_deadline`, deferring what is left to the next cycle."""
    report = RunReport(started_at=datetime.now(UTC).isoformat())
    domains = settings.enabled_domains
    tally = LoadTally()
    parts = CycleParts(
        settings=settings,
        engine=engine,
        factory=tally.wrap(factory or default_browser_factory(settings)),
        policies=partial(policy_for, deadline=deadline),
        ingestor=Ingestor(engine, universe_for(settings)) if STOCKS in domains else None,
        sports=prepare_sports(settings, engine, report) if SPORTS in domains else None,
    )
    sports = parts.sports
    results: dict[str, dict[str, Any]] = {}
    for crawled in crawl_all(parts, platforms, settings.crawl_workers):
        results.update(crawled)
    report.offline, offline = offline_verdict(results, tally)
    report.answered_loads, report.unanswered_loads = tally.totals()
    record_results(report, results, offline)
    if sports is not None:
        report.sports["discovery"] = sports_cycle.discover_names(
            settings, engine, datetime.now(UTC)
        )
    # Timestamped in the scheduled log, so a long tail shows which side of it the time went.
    log.info("crawls done; pruning and exporting")
    DbThrottleStore(engine).prune(datetime.now(UTC) - timedelta(days=REQUEST_LOG_RETENTION_DAYS))
    if export:
        until = export_deadline(deadline, settings.cycle_minutes) if deadline else None
        exported = export_to_lake(engine, settings, datetime.now(UTC), until=until)
        report.export = [asdict(d) for d in exported.datasets]
        report.lake_down = exported.lake_down
        report.errors.extend(f"export {d.dataset}: {d.error}" for d in exported.datasets if d.error)
    report.finished_at = datetime.now(UTC).isoformat()
    return report


def write_report(report: RunReport, logs_dir: Path) -> Path:
    logs_dir.mkdir(parents=True, exist_ok=True)
    path = logs_dir / REPORT_FILE
    body = {**asdict(report), "ok": report.ok}
    path.write_text(json.dumps(body, indent=2, default=str), encoding="utf-8")
    return path


def start_jitter_s(cycle_minutes: float) -> float:
    """A random 0-20% of a cycle, in seconds: the wait before a scheduled `scrape`.

    On a fixed scheduler grid that spreads the gap between cycles over 0.8-1.2x
    `CYCLE_MINUTES` -- the same spread `run_forever` sleeps.
    """
    return cycle_minutes * 60 * _JITTER.uniform(0.0, 0.2)


def run_forever(
    settings: Settings,
    engine: Engine,
    platforms: tuple[str, ...],
    cycles: int | None = None,
    export: bool = True,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Repeat `run_cycle` every `CYCLE_MINUTES` (+/- 20% jitter), `cycles` times or forever."""
    done = 0
    while cycles is None or done < cycles:
        report = run_cycle(settings, engine, platforms, export=export)
        path = write_report(report, settings.logs_dir)
        log.info("cycle %s -- report at %s", "ok" if report.ok else "had errors", path)
        done += 1
        if cycles is None or done < cycles:
            sleep(settings.cycle_minutes * 60 * _JITTER.uniform(0.8, 1.2))
