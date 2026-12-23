import random
from dataclasses import replace
from datetime import timedelta

import pytest
from conftest import (
    NOW,
    Clock,
    FakeBrowser,
    old_reddit_html,
    old_reddit_page,
    old_reddit_thread_html,
    reddit_comment,
    reddit_submission,
)
from sqlalchemy import select

from social_scraper.db import repository, schema
from social_scraper.fetch import FetchFailed, PageResult
from social_scraper.pipeline import Ingestor
from social_scraper.reddit import scraper as scraper_mod
from social_scraper.reddit.oldhtml import parse_old_listing, parse_old_thread
from social_scraper.reddit.scraper import (
    RedditRunStats,
    RedditScraper,
    classify,
    listing_url,
    subreddit_url,
    wants_opening,
)
from social_scraper.throttle import (
    CHALLENGED,
    ERROR_STREAK,
    OK,
    RATE_LIMITED,
    SERVER_ERROR,
    TIMED_OUT,
    Block,
    MemoryThrottleStore,
    Policy,
    Throttle,
)

BASE = "https://old.reddit.com/r/wallstreetbets/"
NEW, COMMENTS, TOP = BASE + "new/", BASE + "comments/", BASE + "top/"
T0 = NOW.timestamp()


def page(children, next_url=None):
    return old_reddit_page(children, next_url)


EMPTY = page([])
FRONT = PageResult(200, BASE, html="<html></html>", text="r/wallstreetbets")


class InOrder(random.Random):
    """Crawls subreddits and listings in the order given, for a test about which come
    after."""

    def shuffle(self, x) -> None:
        return None


class Reversed(random.Random):
    def shuffle(self, x) -> None:
        x.reverse()


def scraper(engine, universe, browser, clock=None, **kw):
    clock = clock or Clock()
    store = MemoryThrottleStore()
    throttle = Throttle(
        Policy("reddit", 0, 0, 1000, 1000), store, clock=clock, sleep=lambda s: None
    )
    ingestor = Ingestor(engine, universe, clock)
    options = scraper_mod.RedditOptions(**kw)
    return RedditScraper(browser, throttle, ingestor, engine, options, clock), store


def test_urls_are_old_reddit_pages_a_person_would_open():
    assert subreddit_url("stocks") == "https://old.reddit.com/r/stocks/"
    assert listing_url("stocks", "new") == "https://old.reddit.com/r/stocks/new/"
    assert listing_url("stocks", "top", "t=day") == "https://old.reddit.com/r/stocks/top/?t=day"


@pytest.mark.parametrize(
    ("result", "outcome"),
    [
        (PageResult(429, "u"), RATE_LIMITED),
        (PageResult(403, "u", text="You've been blocked by network security."), CHALLENGED),
        (PageResult(200, "u", text="Please complete the CAPTCHA"), CHALLENGED),
        (PageResult(200, "u", text="You've been blocked by network security."), CHALLENGED),
        (PageResult(502, "u"), SERVER_ERROR),
        (PageResult(None, "u"), SERVER_ERROR),
        (PageResult(404, "u"), OK),
        (EMPTY, OK),
    ],
)
def test_classify(result, outcome):
    assert classify(result)[0] == outcome


def test_crawl_listing_follows_next_until_an_empty_page_and_stores_cursor(engine, universe):
    page2 = BASE + "new/?count=25&after=t3_b"
    browser = FakeBrowser(
        {
            NEW: page([reddit_submission("a", T0), reddit_submission("b", T0 - 60)], page2),
            page2: EMPTY,
        }
    )
    s, store = scraper(engine, universe, browser, max_pages=3)
    stats = s.crawl_listing("wallstreetbets", "new")
    assert stats.stored == 2
    assert browser.calls == [NEW, page2]  # the page's own "next" link, then stop
    with engine.connect() as conn:
        assert float(repository.get_state(conn, "reddit:wallstreetbets:new")) == T0
    assert len(store.requests) == 2


def test_crawl_listing_stops_without_a_next_link(engine, universe):
    browser = FakeBrowser({NEW: page([reddit_submission("a", T0)])})
    s, _ = scraper(engine, universe, browser, max_pages=3)
    s.crawl_listing("wallstreetbets", "new")
    assert browser.calls == [NEW]


def test_crawl_listing_never_follows_a_next_link_off_old_reddit(engine, universe):
    off_site = "https://evil.example/r/wallstreetbets/new/?after=t3_b"
    browser = FakeBrowser({NEW: page([reddit_submission("a", T0)], off_site)})
    s, _ = scraper(engine, universe, browser, max_pages=3)
    s.crawl_listing("wallstreetbets", "new")
    assert browser.calls == [NEW]


def test_crawl_listing_stops_at_max_pages(engine, universe):
    browser = FakeBrowser()
    browser.default = page([reddit_submission("a", T0)], BASE + "new/?count=25&after=t3_a")
    s, _ = scraper(engine, universe, browser, max_pages=2)
    s.crawl_listing("wallstreetbets", "new")
    assert len(browser.calls) == 2


def test_incremental_crawl_stops_at_already_seen(engine, universe):
    listing = page(
        [reddit_submission("a", T0), reddit_submission("old", T0 - 3600)],
        BASE + "new/?count=25&after=t3_old",
    )
    browser = FakeBrowser({NEW: listing})
    s, _ = scraper(engine, universe, browser, max_pages=5)
    with engine.begin() as conn:
        repository.set_state(conn, "reddit:wallstreetbets:new", str(T0 - 1800), NOW)
    s.crawl_listing("wallstreetbets", "new")
    assert len(browser.calls) == 1


def stored_body(engine, external_id):
    with engine.connect() as conn:
        return conn.execute(
            select(schema.posts.c.body).where(schema.posts.c.external_id == external_id)
        ).scalar_one()


def self_post(post_id, created, **kw):
    return reddit_submission(post_id, created, selftext=f"text of {post_id}", **kw)


def thread_page(thing):
    return PageResult(200, "u", html=old_reddit_thread_html(thing))


def post_url(post_id):
    return f"https://old.reddit.com/r/wallstreetbets/comments/{post_id}/post/"


def listed(thing):
    """`thing` as a listing shows it: a self post without its text."""
    (post,), _ = parse_old_listing(old_reddit_html([thing]))
    return post


def test_wants_opening_only_a_new_self_post_the_listing_showed_without_text():
    assert wants_opening(listed(self_post("a", T0)), T0 - 1)
    assert not wants_opening(listed(self_post("a", T0)), T0)  # not newer than the cursor
    link = reddit_submission("l", T0, is_self=False, domain="example.com")
    assert not wants_opening(listed(link), 0)
    assert not wants_opening(listed(reddit_comment("c", T0)), 0)
    with_text = parse_old_thread(old_reddit_thread_html(self_post("a", T0)), "a")
    assert not wants_opening(with_text, 0)  # already has its text


def test_new_self_posts_are_opened_for_their_text_up_to_the_cap(engine, universe):
    a, b, c = self_post("a", T0), self_post("b", T0 - 60), self_post("c", T0 - 120)
    browser = FakeBrowser(
        {NEW: page([a, b, c]), post_url("a"): thread_page(a), post_url("b"): thread_page(b)}
    )
    s, _ = scraper(engine, universe, browser, post_opens=2)
    stats = s.crawl_listing("wallstreetbets", "new")
    assert stats.stored == 3
    assert browser.calls == [NEW, post_url("a"), post_url("b")]  # newest first, then capped
    assert stored_body(engine, "a") == "text of a" and stored_body(engine, "b") == "text of b"
    assert stored_body(engine, "c") is None  # past the cap: its title only


def test_link_posts_and_posts_seen_before_are_not_opened(engine, universe):
    link = reddit_submission("l", T0, is_self=False, domain="example.com")
    old = self_post("old", T0 - 3600)
    browser = FakeBrowser({NEW: page([link, old])})
    s, _ = scraper(engine, universe, browser, post_opens=5)
    with engine.begin() as conn:
        repository.set_state(conn, "reddit:wallstreetbets:new", str(T0 - 1800), NOW)
    s.crawl_listing("wallstreetbets", "new")
    assert browser.calls == [NEW]


def test_no_post_is_opened_without_opens(engine, universe):
    browser = FakeBrowser({NEW: page([self_post("a", T0)])})
    s, _ = scraper(engine, universe, browser)  # post_opens defaults to 0
    s.crawl_listing("wallstreetbets", "new")
    assert browser.calls == [NEW]


def test_the_top_refresh_opens_nothing(engine, universe):
    browser = FakeBrowser({TOP: page([self_post("a", T0)])})
    s, _ = scraper(engine, universe, browser, post_opens=5)
    s.crawl_listing("wallstreetbets", "top", extra="t=day", pages=1, incremental=False)
    assert browser.calls == [BASE + "top/?t=day"]


@pytest.mark.parametrize("refresh", [False, True], ids=["next-cycle", "top-refresh"])
def test_a_later_listing_keeps_the_text_an_opened_post_gave(engine, universe, refresh):
    """A listing never holds a self post's text, so seeing the post again must not erase
    the text its own page gave, nor the symbols found in it (robo QA of #223)."""
    a = reddit_submission("a", T0, title="post", selftext="loading up on $NVDA calls")
    browser = FakeBrowser({NEW: page([a]), TOP: page([a]), post_url("a"): thread_page(a)})
    s, _ = scraper(engine, universe, browser, post_opens=1)
    s.crawl_listing("wallstreetbets", "new")
    if refresh:
        s.crawl_listing("wallstreetbets", "top", extra="t=day", pages=1, incremental=False)
    else:
        s.crawl_listing("wallstreetbets", "new")
    assert browser.calls.count(post_url("a")) == 1
    assert stored_body(engine, "a") == "loading up on $NVDA calls"
    with engine.connect() as conn:
        assert conn.execute(select(schema.posts.c.symbols)).scalar_one() == ["NVDA"]


def test_a_deleted_post_keeps_its_title_and_the_crawl_goes_on(engine, universe):
    browser = FakeBrowser({NEW: page([self_post("a", T0)]), post_url("a"): PageResult(404, "u")})
    s, _ = scraper(engine, universe, browser, post_opens=1)
    stats = s.crawl_listing("wallstreetbets", "new")
    assert stats.stored == 1 and stored_body(engine, "a") is None and not s.stats.errors


def test_a_timeout_on_opening_a_post_costs_its_text_not_the_listing(engine, universe):
    b = self_post("b", T0 - 60)
    browser = FakeBrowser(
        {
            NEW: page([self_post("a", T0), b]),
            post_url("a"): TIMED_OUT_PAGE,
            post_url("b"): thread_page(b),
        }
    )
    s, _ = scraper(engine, universe, browser, post_opens=2)
    stats = s.crawl_listing("wallstreetbets", "new")
    assert stats.stored == 2 and stored_body(engine, "a") is None
    assert stored_body(engine, "b") == "text of b"
    assert any("post a" in n and "timed out" in n for n in s.stats.notices)
    assert not s.stats.errors


def test_an_unparseable_post_page_is_an_error_and_keeps_the_title(engine, universe):
    browser = FakeBrowser(
        {NEW: page([self_post("a", T0)]), post_url("a"): PageResult(200, "u", html="<p>")}
    )
    s, _ = scraper(engine, universe, browser, post_opens=1)
    stats = s.crawl_listing("wallstreetbets", "new")
    assert stats.stored == 1 and stored_body(engine, "a") is None
    assert "post a: unparseable" in s.stats.errors[0]


def test_a_block_on_opening_a_post_stops_the_run(engine, universe):
    browser = FakeBrowser(
        {
            NEW: page([self_post("a", T0)]),
            post_url("a"): PageResult(403, "u", text="Forbidden"),
            COMMENTS: EMPTY,
        }
    )
    s, store = scraper(engine, universe, browser, post_opens=1)
    stats = s.run(("wallstreetbets",), InOrder(), warm=False)
    assert browser.calls == [NEW, post_url("a")]
    assert "HTTP 403" in stats.notices[0]
    assert store.get_block("reddit").blocked_until is not None


def test_each_run_gets_its_own_opens(engine, universe):
    first, second = self_post("a", T0), self_post("b", T0 + 60)
    browser = FakeBrowser(
        {
            NEW: page([first]),
            COMMENTS: EMPTY,
            TOP: EMPTY,
            post_url("a"): thread_page(first),
            post_url("b"): thread_page(second),
        }
    )
    s, _ = scraper(engine, universe, browser, post_opens=1)
    s.run(("wallstreetbets",), InOrder(), warm=False)
    browser.pages[NEW] = page([second, first])
    s.run(("wallstreetbets",), InOrder(), warm=False)
    assert post_url("a") in browser.calls and post_url("b") in browser.calls


def test_fetch_raises_on_wall_and_records_it(engine, universe):
    browser = FakeBrowser({BASE: PageResult(403, "u", text="blocked by network security")})
    s, store = scraper(engine, universe, browser)
    with pytest.raises(FetchFailed) as exc:
        s.fetch(NEW, "listing:new")
    assert exc.value.outcome == CHALLENGED
    assert store.get_block("reddit").blocked_until is not None


def test_a_js_challenge_mid_crawl_stops_the_run_as_a_block(engine, universe):
    """Met after the warm-up cleared it, the interstitial means the session lost Reddit's
    trust: stop, rather than reload into a harder wall."""
    browser = FakeBrowser({NEW: CHALLENGE, COMMENTS: page([reddit_comment("c", T0)])})
    s, store = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",), InOrder(), warm=False)
    assert browser.calls == [NEW]
    assert "JavaScript challenge" in stats.notices[0]
    assert store.get_block("reddit").blocked_until is not None


def test_run_warms_up_crawls_and_refreshes(engine, universe):
    listing = page([reddit_submission("a", T0), reddit_comment("c", T0)])
    browser = FakeBrowser({NEW: listing, COMMENTS: listing, TOP: listing, BASE: FRONT})
    s, _ = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",))
    assert isinstance(stats, RedditRunStats)
    assert browser.calls[0] == BASE  # warm-up first: the subreddit's front page
    assert BASE + "top/?t=day" in browser.calls
    assert stats.requests == 4 and not stats.errors


def test_run_visits_a_subreddits_listings_in_the_order_the_rng_gives(engine, universe):
    browser = FakeBrowser({NEW: EMPTY, COMMENTS: EMPTY, TOP: EMPTY})
    s, _ = scraper(engine, universe, browser)
    s.run(("wallstreetbets",), Reversed(), warm=False)
    assert browser.calls[:2] == [COMMENTS, NEW]


def test_run_skips_the_warm_up_for_an_already_warm_browser(engine, universe):
    listing = page([reddit_submission("a", T0)])
    browser = FakeBrowser({NEW: listing, COMMENTS: listing, TOP: listing})
    s, _ = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",), warm=False)
    assert BASE not in browser.calls and stats.requests == 3


def test_refresh_is_not_repeated_within_the_interval(engine, universe):
    browser = FakeBrowser({NEW: EMPTY, COMMENTS: EMPTY, TOP: EMPTY, BASE: FRONT})
    clock = Clock()
    s, _ = scraper(engine, universe, browser, clock=clock, refresh_hours=6)
    s.run(("wallstreetbets",))
    clock.now = NOW + timedelta(hours=1)
    s.run(("wallstreetbets",))
    assert sum("/top/" in c for c in browser.calls) == 1


def test_the_cycle_deadline_ends_the_run_with_what_it_crawled(engine, universe):
    listing = page([reddit_submission("a", T0)])
    browser = FakeBrowser({NEW: listing, COMMENTS: listing})
    s, store = scraper(engine, universe, browser)
    s.throttle = Throttle(
        Policy("reddit", 30, 30, 1000, 1000, deadline=NOW + timedelta(seconds=10)),
        store,
        clock=Clock(),
        sleep=lambda s: None,
    )
    stats = s.run(("wallstreetbets",), warm=False)
    assert stats.requests == 1 and stats.ingest.stored == 1 and not stats.errors
    assert len(stats.notices) == 1 and "out of cycle time" in stats.notices[0]


def test_run_stops_on_wall_without_raising(engine, universe):
    browser = FakeBrowser()
    browser.default = PageResult(429, "u")
    s, _ = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets", "stocks"))
    assert len(browser.calls) == 1
    # The day's only failed load: the backoff is the response (`Throttle.notice`).
    assert stats.notices and not stats.errors


def test_a_rate_limit_again_within_the_day_is_a_notice(engine, universe):
    browser = FakeBrowser()
    browser.default = PageResult(429, "u")
    s, _ = scraper(engine, universe, browser)
    s.throttle.record(RATE_LIMITED, "listing:new", 429, "HTTP 429")
    s.throttle.record(OK, "listing:new", 200)
    stats = s.run(("wallstreetbets",))
    assert len(browser.calls) == 1 and stats.notices and not stats.errors


def test_a_rate_limit_the_longest_pause_answers_is_an_error(engine, universe):
    browser = FakeBrowser()
    browser.default = PageResult(429, "u")
    s, _ = scraper(engine, universe, browser)
    p = s.throttle.policy
    s.throttle.policy = replace(p, backoff_max_minutes=2 * p.backoff_base_minutes)
    s.throttle.record(RATE_LIMITED, "listing:new", 429, "HTTP 429")
    s.throttle.record(OK, "listing:new", 200)
    stats = s.run(("wallstreetbets",))
    assert len(browser.calls) == 1 and "HTTP 429" in stats.errors[0]


CHALLENGE = PageResult(
    200,
    "https://old.reddit.com/?solution=abc&js_challenge=1&jsc_token=def",
    text="You've been blocked by network security. If you think you've been blocked...",
)


def test_is_js_challenge():
    assert scraper_mod.is_js_challenge(CHALLENGE)
    assert scraper_mod.is_js_challenge(PageResult(200, BASE, text="blocked by network security"))
    assert not scraper_mod.is_js_challenge(PageResult(200, BASE, text="r/wallstreetbets"))
    # A 403 block is a real block, not the interstitial.
    assert not scraper_mod.is_js_challenge(
        PageResult(403, BASE, text="blocked by network security")
    )


class ChallengeOnce(FakeBrowser):
    """A fresh profile: the first page load is the challenge, the next passes."""

    def __init__(self, challenges: int = 1) -> None:
        super().__init__({BASE: FRONT})
        self.default = EMPTY
        self.challenges = challenges

    def get_html(self, url):
        if self.challenges:
            self.challenges -= 1
            self.calls.append(url)
            return CHALLENGE
        return super().get_html(url)


def test_warm_up_clears_the_js_challenge_on_a_later_load(engine, universe):
    browser = ChallengeOnce()
    s, store = scraper(engine, universe, browser)
    s.warm_up("wallstreetbets")
    assert browser.calls == [BASE, BASE]
    assert store.get_block("reddit").blocked_until is None  # the interstitial is no block


def test_warm_up_gives_up_after_repeated_challenges(engine, universe):
    browser = ChallengeOnce(challenges=scraper_mod.WARM_UP_ATTEMPTS)
    s, store = scraper(engine, universe, browser)
    with pytest.raises(FetchFailed) as exc:
        s.warm_up("wallstreetbets")
    assert exc.value.outcome == CHALLENGED
    assert store.get_block("reddit").blocked_until is not None
    assert len(browser.calls) == scraper_mod.WARM_UP_ATTEMPTS


def test_warm_up_failure_is_reported(engine, universe):
    browser = FakeBrowser({BASE: PageResult(403, "u", text="blocked")})
    s, _ = scraper(engine, universe, browser)
    with pytest.raises(FetchFailed):
        s.warm_up("wallstreetbets")
    assert "warm-up" in s.stats.notices[0] and s.stats.errors == []


def test_warm_up_failure_after_a_held_block_is_an_error(engine, universe):
    browser = FakeBrowser({BASE: PageResult(403, "u", text="blocked")})
    s, store = scraper(engine, universe, browser)
    store.set_block("reddit", Block(None, "challenged: HTTP 403", 1), NOW)
    with pytest.raises(FetchFailed):
        s.warm_up("wallstreetbets")
    assert "warm-up" in s.stats.errors[0] and s.stats.notices == []


def test_a_first_403_mid_run_is_a_notice_that_ends_the_run(engine, universe):
    """2026-10-12: one anonymous 403 after 21 good loads paused Reddit for its cooldown,
    as it should, and also failed the scheduled scrape -- for a block only waiting lifts."""
    listing = page([reddit_submission("a", T0)])
    browser = FakeBrowser({NEW: listing, COMMENTS: listing, TOP: listing})
    stocks = "https://old.reddit.com/r/stocks/"
    browser.pages[stocks + "new/"] = PageResult(403, "u", text="Forbidden")
    s, store = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets", "stocks", "thetagang"), InOrder(), warm=False)
    assert stats.errors == [] and len(stats.notices) == 1
    assert "r/stocks/new: challenged: HTTP 403" in stats.notices[0]
    assert not any("thetagang" in c for c in browser.calls)  # the run stopped there
    assert store.get_block("reddit").blocked_until is not None


def test_a_403_on_the_first_load_after_the_cooldown_is_an_error(engine, universe):
    browser = FakeBrowser({NEW: PageResult(403, "u", text="Forbidden")})
    s, store = scraper(engine, universe, browser)
    store.set_block("reddit", Block(None, "challenged: HTTP 403", 1), NOW)
    stats = s.run(("wallstreetbets",), InOrder(), warm=False)
    assert stats.notices == [] and len(stats.errors) == 1 and "403" in stats.errors[0]


def test_error_on_one_listing_continues_with_the_next(engine, universe):
    browser = FakeBrowser(
        {
            NEW: PageResult(200, "u", html="<html><body>no listing</body></html>"),
            COMMENTS: page([reddit_comment("c", T0)]),
            TOP: EMPTY,
            BASE: FRONT,
        }
    )
    s, _ = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",))
    assert stats.ingest.stored == 1
    assert any("new" in e and "unparseable" in e for e in stats.errors)


def test_one_server_error_is_a_notice_and_the_crawl_goes_on(engine, universe):
    browser = FakeBrowser(
        {NEW: PageResult(502, "u"), COMMENTS: page([reddit_comment("c", T0)]), TOP: EMPTY}
    )
    s, _ = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",), warm=False)
    assert stats.errors == [] and any("HTTP 502" in n for n in stats.notices)
    assert stats.ingest.stored == 1


def test_server_errors_in_a_row_pause_and_end_the_run_as_notices(engine, universe):
    browser = FakeBrowser()
    browser.default = PageResult(500, "u")
    s, store = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets", "stocks"), warm=False)
    assert len(browser.calls) == ERROR_STREAK
    assert len(stats.notices) == ERROR_STREAK and stats.errors == []
    assert store.get_block("reddit").blocked_until is not None


def test_a_page_with_no_html_is_reported_unparseable_not_raised(engine, universe):
    browser = FakeBrowser({NEW: PageResult(200, "u"), BASE: FRONT})
    browser.default = EMPTY
    s, _ = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",))
    assert any("unparseable" in e for e in stats.errors)


def test_empty_subreddit_list_does_nothing(engine, universe):
    browser = FakeBrowser()
    s, _ = scraper(engine, universe, browser)
    s.run(())
    assert browser.calls == []


def test_missing_subreddit_404_is_not_an_error(engine, universe):
    gone = PageResult(404, "u")
    browser = FakeBrowser({BASE: FRONT, NEW: gone, COMMENTS: gone, TOP: gone})
    s, _ = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",))
    assert stats.errors == []


TIMED_OUT_PAGE = PageResult(None, "u", timed_out=True)


def test_a_timed_out_load_classifies_as_a_timeout():
    assert classify(TIMED_OUT_PAGE) == (TIMED_OUT, "page load timed out")


def test_one_timed_out_listing_is_a_notice_and_the_crawl_goes_on(engine, universe):
    """2026-10-08: one 45 s `Page.goto` timeout, on a machine a backfill was loading,
    ended the platform's crawl and failed the scheduled scrape."""
    browser = FakeBrowser(
        {NEW: TIMED_OUT_PAGE, COMMENTS: page([reddit_comment("c", T0)]), TOP: EMPTY}
    )
    s, store = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",), warm=False)
    assert stats.errors == []
    assert any("new" in n and "timed out" in n for n in stats.notices)
    assert stats.ingest.stored == 1 and stats.requests == 3
    # Recorded against the breaker as a plain error, which the next success clears.
    assert store.get_block("reddit").consecutive_failures == 0


def test_timeouts_in_a_row_pause_and_end_the_run_as_notices(engine, universe):
    browser = FakeBrowser()
    browser.default = TIMED_OUT_PAGE
    s, store = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets", "stocks"), warm=False)
    assert len(browser.calls) == ERROR_STREAK
    assert stats.errors == [] and len(stats.notices) == ERROR_STREAK
    assert all("timed out" in n for n in stats.notices)
    assert store.get_block("reddit").blocked_until is not None


def test_a_timeout_after_failing_runs_is_an_error_at_once(engine, universe):
    """The streak is the breaker's persisted count, so a platform that keeps timing out
    across cycles -- through the pause the streak set -- is not a notice every cycle."""
    browser = FakeBrowser()
    browser.default = TIMED_OUT_PAGE
    s, store = scraper(engine, universe, browser)
    store.set_block("reddit", Block(None, "error: HTTP 502", ERROR_STREAK), NOW)
    stats = s.run(("wallstreetbets",), warm=False)
    assert len(browser.calls) == 1 and stats.notices == [] and len(stats.errors) == 1


def test_a_timed_out_warm_up_is_a_notice(engine, universe):
    browser = FakeBrowser({BASE: TIMED_OUT_PAGE})
    s, _ = scraper(engine, universe, browser)
    stats = s.run(("wallstreetbets",))
    assert browser.calls == [BASE]
    assert stats.errors == [] and "warm-up" in stats.notices[0]
