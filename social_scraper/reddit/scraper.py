"""Incremental subreddit crawl through the browser, reading old.reddit.com pages.

Reddit refuses its `.json` listings to this network ("You've been blocked by network
security": the scraper's Chrome signed in or not, headless or not, and a person's
everyday Chrome, 2026-12-22) while still serving its HTML. So the crawl reads the
pages a person would, on old.reddit.com, whose markup is plain and stable
(`oldhtml.py`). Per subreddit, each cycle:

1. `/r/<sub>/new/` -- every new submission, paging back until a post already seen.
2. `/r/<sub>/comments/` -- the subreddit-wide newest-comments stream: comments across
   every thread on one page, which is where most of the sentiment on r/wallstreetbets
   lives (the daily threads), at a fraction of the cost of opening threads one by one.
3. `/r/<sub>/top/?t=day`, every `refresh_hours` -- re-observes the day's posts so their
   engagement snapshots show how they matured, not just the score at minute one.

To read as a person rather than a crawler: every load is a real page through the
signed-in profile, paced by the throttle (`reddit_min_delay_s`..`reddit_max_delay_s`
apart, hourly and daily budgets, active hours); subreddits come in a random order, and
the two listings of each in a random order too; a further page is reached by following
the page's own "next" link, as a reader clicks it, never by building a cursor URL.

The newest post time seen per listing is the cursor, persisted in `crawl_state`.
"""

from __future__ import annotations

import logging
import random
import secrets
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

from sqlalchemy.engine import Engine

from social_scraper.db import repository
from social_scraper.fetch import Browser, FetchFailed, PageResult
from social_scraper.pipeline import IngestStats, PostIngestor
from social_scraper.models import Post
from social_scraper.reddit.oldhtml import OLD_HOST, parse_old_listing, parse_old_thread
from social_scraper.throttle import (
    CHALLENGED,
    OK,
    RATE_LIMITED,
    SERVER_ERROR,
    TIMED_OUT,
    TRANSIENT,
    OutOfTime,
    Throttle,
)

log = logging.getLogger(__name__)

OLD_BASE = f"https://{OLD_HOST}"
_WALL_MARKERS = ("captcha", "prove your humanity", "verify you are human", "whoa there")
# A fresh profile's first page load is a JavaScript challenge that renders "blocked by
# network security" with HTTP 200; the next load passes and Reddit issues the session.
# Measured 2026-09-28.
WARM_UP_ATTEMPTS = 3
LISTINGS = ("new", "comments")


def is_js_challenge(result: PageResult) -> bool:
    """The interstitial a new browser gets before Reddit trusts it with a session."""
    return "js_challenge=1" in result.final_url or (
        result.status == 200 and "blocked by network security" in result.text.lower()
    )


def subreddit_url(sub: str) -> str:
    return f"{OLD_BASE}/r/{quote(sub)}/"


def listing_url(sub: str, listing: str, extra: str = "") -> str:
    """A listing's first page, as a person types or bookmarks it: no cursor, no limit."""
    url = f"{subreddit_url(sub)}{listing}/"
    return f"{url}?{extra}" if extra else url


def classify(result: PageResult) -> tuple[str, str]:
    """What a Reddit page load means for the throttle: `(outcome, detail)`.

    The JavaScript interstitial (`is_js_challenge`) is a block here: the warm-up clears it
    before any listing, so meeting it again mid-crawl means Reddit has stopped trusting
    the session, and the crawl stops rather than retrying into a harder wall.
    """
    status, text = result.status, result.text.lower()
    if result.timed_out:
        return TIMED_OUT, "page load timed out"
    if status == 429:
        return RATE_LIMITED, "HTTP 429"
    if any(marker in text for marker in _WALL_MARKERS):
        return CHALLENGED, f"challenge page at {result.final_url}"
    if status in (401, 403):
        return CHALLENGED, f"HTTP {status} (network or account block)"
    if is_js_challenge(result):
        return CHALLENGED, f"JavaScript challenge at {result.final_url}"
    if status is None or status >= 500:
        return SERVER_ERROR, f"HTTP {status}"
    if status == 404:
        return OK, "not found (banned, private or renamed subreddit)"
    # A page that answered but is no listing -- an interstitial, a layout change -- is the
    # parser's to report (`oldhtml.parse_old_listing` raises), as an unparseable page.
    return OK, ""


def wants_opening(post: Post, seen_through: float) -> bool:
    """A self post newer than the listing's cursor that the listing showed without its
    text, and that has a permalink to open."""
    return (
        post.kind == "submission"
        and post.body is None
        and bool(post.raw.get("is_self"))
        and bool(post.raw.get("permalink"))
        and post.created_at.timestamp() > seen_through
    )


@dataclass
class RedditRunStats:
    requests: int = 0
    ingest: IngestStats = field(default_factory=IngestStats)
    errors: list[str] = field(default_factory=list)
    notices: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RedditOptions:
    max_pages: int = 3
    refresh_hours: float = 6.0
    ignore_authors: frozenset[str] = frozenset()
    # New self posts opened a run for their text (`Settings.reddit_post_opens_per_cycle`).
    post_opens: int = 0


class RedditScraper:
    def __init__(
        self,
        browser: Browser,
        throttle: Throttle,
        ingestor: PostIngestor,
        engine: Engine,
        options: RedditOptions | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        options = options or RedditOptions()
        self.browser = browser
        self.throttle = throttle
        self.ingestor = ingestor
        self.engine = engine
        self.max_pages = options.max_pages
        self.refresh_hours = options.refresh_hours
        self.ignore_authors = options.ignore_authors
        self.post_opens = options.post_opens
        self.opens_left = options.post_opens
        self.clock = clock
        self.stats = RedditRunStats()

    def run(
        self, subreddits: tuple[str, ...], rng: random.Random | None = None, warm: bool = True
    ) -> RedditRunStats:
        """Crawl every subreddit once, in random order.

        `ThrottleStop` propagates (the platform is paused or out of budget), except the
        cycle's deadline, which ends the run with what it crawled and a notice. A wall or
        rate limit ends the run early; the throttle has already recorded the pause.
        `warm=False` skips the warm-up, for a browser an earlier run already warmed.
        """
        order = list(subreddits)
        if not order:
            return self.stats
        rng = rng or secrets.SystemRandom()
        rng.shuffle(order)
        self.opens_left = self.post_opens
        try:
            if warm:
                self.warm_up(order[0])
            for sub in order:
                listings = list(LISTINGS)
                rng.shuffle(listings)
                for listing in listings:
                    self._guarded(sub, listing)
                if self._refresh_due(sub):
                    self._guarded(sub, "top", extra="t=day", pages=1, incremental=False)
        except OutOfTime as exc:
            self.stats.notices.append(str(exc))
        except FetchFailed as exc:
            log.warning("reddit run stopped: %s", exc)
        return self.stats

    def warm_up(self, sub: str) -> None:
        """Land on a subreddit's front page before any listing, as a person arriving would.

        Measured, not guessed: a profile without a Reddit session first gets a
        JavaScript challenge (`is_js_challenge`); the next load passes and establishes
        the session. So load the subreddit page until it is not the challenge, up to
        `WARM_UP_ATTEMPTS` times, each throttled and counted like any other request. A
        profile that already has a session passes on the first load.
        """
        url = subreddit_url(sub)
        for _ in range(WARM_UP_ATTEMPTS):
            self.throttle.acquire()
            result = self.browser.get_html(url)
            self.stats.requests += 1
            if is_js_challenge(result):
                # Expected once per new profile; not a block, so the breaker is untouched.
                self.throttle.record(OK, "warm_up:js_challenge", result.status)
                continue
            outcome, detail = classify(result)
            self.throttle.record(outcome, "warm_up", result.status, detail)
            if outcome == OK:
                return
            self._failed(f"warm-up r/{sub}: {detail}", outcome)
            raise FetchFailed(outcome, detail)
        detail = f"JavaScript challenge not cleared after {WARM_UP_ATTEMPTS} loads"
        self.throttle.record(CHALLENGED, "warm_up", None, detail)
        self._failed(f"warm-up r/{sub}: {detail}", CHALLENGED)
        raise FetchFailed(CHALLENGED, detail)

    def _guarded(self, sub: str, listing: str, **kwargs) -> None:
        try:
            self.crawl_listing(sub, listing, **kwargs)
        except FetchFailed as exc:
            self._failed(f"r/{sub}/{listing}: {exc}", exc.outcome)
            # A timeout or 5xx streak stops the run here: the breaker has just paused the
            # platform, and the next `acquire` would end it as a skip, losing this run.
            if exc.outcome in (CHALLENGED, RATE_LIMITED) or (
                exc.outcome in TRANSIENT and self.throttle.failing()
            ):
                raise
        except ValueError as exc:
            self.stats.errors.append(f"r/{sub}/{listing}: unparseable page ({exc})")

    def _failed(self, line: str, outcome: str) -> bool:
        """Record a failed load: a notice when it timed out or met a server error short of
        outliving a pause, was a first challenge, or a rate limit the backoff still answers
        (`Throttle.notice`), else an error. True when
        it was a notice."""
        if self.throttle.notice(outcome):
            self.stats.notices.append(line)
            return True
        self.stats.errors.append(line)
        return False

    def crawl_listing(
        self,
        sub: str,
        listing: str,
        *,
        extra: str = "",
        pages: int | None = None,
        incremental: bool = True,
    ) -> IngestStats:
        """Page through one listing, newest first, until reaching what was already seen.

        A further page is the one the page's own "next" link names (`oldhtml.next_page`).
        """
        key = f"reddit:{sub}:{listing}"
        with self.engine.connect() as conn:
            seen_through = float(repository.get_state(conn, key) or 0)
        newest, stats = seen_through, IngestStats()
        url: str | None = listing_url(sub, listing, extra)
        for _ in range(pages or self.max_pages):
            if url is None:
                break
            result = self.fetch(url, f"listing:{listing}")
            if result.status == 404:
                break
            posts, url = parse_old_listing(result.html, self.ignore_authors)
            if incremental:
                posts = [self._with_body(p, seen_through) for p in posts]
            stats.add(self.ingestor.ingest(posts))
            stamps = [p.created_at.timestamp() for p in posts]
            newest = max([newest, *stamps])
            if not stamps or (incremental and min(stamps) <= seen_through):
                break
        now = self.clock()
        with self.engine.begin() as conn:
            if incremental:
                repository.set_state(conn, key, str(newest), now)
            else:
                repository.set_state(conn, f"reddit:{sub}:refresh", now.isoformat(), now)
        self.stats.ingest.add(stats)
        return stats

    def _with_body(self, post: Post, seen_through: float) -> Post:
        """`post` with its text, read by opening it, when it is a new self post the
        listing showed without one and the run has opens left (`post_opens`); else
        `post` as the listing showed it.

        Only a post newer than the listing's cursor is opened: one seen before was
        opened then, or passed over. A failed open costs that post's text, never the
        listing: the post is stored with its title. A block, or a timeout streak that
        paused the platform, still stops the run, raised from `fetch` like any other
        load's.
        """
        if self.opens_left <= 0 or not wants_opening(post, seen_through):
            return post
        self.opens_left -= 1
        try:
            result = self.fetch(f"{OLD_BASE}{post.raw['permalink']}", "post")
        except FetchFailed as exc:
            if exc.outcome not in TRANSIENT or self.throttle.failing():
                raise
            self._failed(f"post {post.external_id}: {exc}", exc.outcome)
            return post
        if result.status == 404:
            return post
        try:
            opened = parse_old_thread(result.html, post.external_id)
        except ValueError as exc:
            self.stats.errors.append(f"post {post.external_id}: unparseable page ({exc})")
            return post
        return opened if opened is not None and opened.body else post

    def fetch(self, url: str, kind: str) -> PageResult:
        """One throttled page load. Raises `FetchFailed` unless it returned content."""
        self.throttle.acquire()
        result = self.browser.get_html(url)
        self.stats.requests += 1
        outcome, detail = classify(result)
        self.throttle.record(outcome, kind, result.status, detail)
        if outcome != OK:
            raise FetchFailed(outcome, f"{detail} <- {url}")
        return result

    def _refresh_due(self, sub: str) -> bool:
        with self.engine.connect() as conn:
            last = repository.get_state(conn, f"reddit:{sub}:refresh")
        if last is None:
            return True
        return self.clock() - datetime.fromisoformat(last) >= timedelta(hours=self.refresh_hours)
