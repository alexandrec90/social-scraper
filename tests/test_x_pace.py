"""X's visits (`x/pace.py`): the pieces, then weeks of the real schedule on a fake clock.

The simulation runs what a scheduled `scrape` runs -- `policy_for`, the real `Throttle`,
`VisitPace`, the breaker and the X crawler over a database -- every 30 minutes with its
start jitter and deadline. Only the clock, the sleep and the browser are fakes.
"""

from __future__ import annotations

import itertools
import random
from collections import Counter
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from conftest import (
    Clock,
    FakeBrowser,
    IsolatedSettings,
    make_universe,
    sqlite_engine,
    x_search_payload,
    x_tweet_classic,
    x_user_classic,
)

from social_scraper.db.throttle_store import DbThrottleStore
from social_scraper.fetch import PageResult, Payload
from social_scraper.models import X, X_PUBLIC
from social_scraper.pipeline import Ingestor
from social_scraper.runner import cycle_deadline, policy_for, x_pages, x_plan
from social_scraper.throttle import (
    CHALLENGED,
    OK,
    PERSON_STEP,
    Pace,
    Policy,
    Throttle,
    ThrottleStop,
    step_taken,
)
from social_scraper.x.pace import (
    MAX_LOCKS,
    RAMP_DAYS,
    RESTART_LOADS,
    VISIT_WINDOW,
    BetweenVisits,
    PaceState,
    Shape,
    VisitPace,
    allowance,
    day_bounds,
    day_total,
    describe,
    draw_visits,
    due_visit,
    lowered_ceiling,
    pace_for,
    read_state,
    shape_for,
)
from social_scraper.x.scraper import XPlan, XScraper

TORONTO = ZoneInfo("America/Toronto")
START = datetime(2027, 1, 4, 0, 0, tzinfo=TORONTO).astimezone(UTC)
DAY = timedelta(days=1)
LOCKED = f"account locked -- {PERSON_STEP} log in"


class Dice(random.Random):
    """The draws of a day, from a seed so that a failing simulation can be run again."""


def rng(seed=1):
    return Dice(seed)


class TimedBrowser(FakeBrowser):
    """Notes when each page loaded."""

    def __init__(self, clock: Clock) -> None:
        super().__init__()
        self.clock = clock
        self.loads: list[datetime] = []

    def capture(self, url, want, scrolls, between):
        self.loads.append(self.clock.now)
        return super().capture(url, want, scrolls, between)


def state(**over):
    return PaceState(**{"since": START.isoformat(), "ceiling": 15, **over})


# --- the pieces ------------------------------------------------------------------------


def test_the_allowance_builds_up_over_the_ramp():
    days = [allowance(state(), START + DAY * d) for d in range(RAMP_DAYS + 5)]
    assert days[0] == RESTART_LOADS and days[RAMP_DAYS] == days[-1] == 15
    assert days == sorted(days) and days[RAMP_DAYS // 2] < 15
    assert allowance(state(ceiling=2), START) == 2, "never above a low ceiling"
    assert allowance(state(ceiling=40), START, account=False) == 40, "no account, no ramp"


@pytest.mark.parametrize(
    ("ceiling", "allowed", "expected"), [(15, 15, 7), (15, 3, 2), (2, 2, 1), (1, 1, 1)]
)
def test_a_lock_lowers_the_ceiling_below_the_pace_it_came_at(ceiling, allowed, expected):
    assert lowered_ceiling(ceiling, allowed) == expected


def test_days_differ_and_some_are_quiet():
    r = rng()
    totals = [day_total(15, r) for _ in range(2000)]
    quiet = totals.count(0) / len(totals)
    assert max(totals) == 15 and 0.1 < quiet < 0.2
    assert 0.1 < sum(0 < t <= 3 for t in totals) / len(totals) < 0.3
    assert day_total(0, r) == 0


def test_visits_keep_their_distance_and_end_inside_the_hours():
    shape = shape_for(IsolatedSettings(), X)
    _, opens, closes = day_bounds(shape.hours, shape.timezone, START)
    for seed in range(200):
        visits = draw_visits(shape, 15, opens, closes, rng(seed))
        starts = [datetime.fromisoformat(at) for at, _ in visits]
        # Six visits are the most that fit, so small ones can leave a load or two out.
        assert len(visits) <= 6 and 12 <= sum(size for _, size in visits) <= 15
        assert opens <= starts[0] and starts[-1] + VISIT_WINDOW <= closes
        assert all(b - a >= shape.gap for a, b in itertools.pairwise(starts))
    assert draw_visits(shape, 0, opens, closes, rng()) == []
    short = draw_visits(shape, 15, opens, opens + timedelta(hours=2), rng())
    assert len(short) == 1, "a short day gets fewer visits, not closer ones"


def test_a_window_over_midnight_belongs_to_the_day_it_opened():
    late = datetime(2027, 1, 5, 1, 0, tzinfo=TORONTO)
    day, opens, closes = day_bounds((22, 6), "America/Toronto", late)
    assert day.isoformat() == "2027-01-04" and opens.hour == 22 and closes.hour == 6
    assert opens < late < closes
    assert day_bounds(None, "UTC", late)[2] - day_bounds(None, "UTC", late)[1] == DAY


def test_due_visit_is_the_one_whose_window_is_open():
    visits = [(START.isoformat(), 2), ((START + DAY / 4).isoformat(), 3)]
    assert due_visit(visits, START) == (START, 2)
    assert due_visit(visits, START + VISIT_WINDOW) is None
    assert due_visit(visits, START + DAY / 4)[1] == 3
    assert due_visit([], START) is None


def test_pace_for_paces_x_only(engine):
    settings = IsolatedSettings()
    assert pace_for(settings, "reddit", engine) is None
    paces: list[Pace] = [pace_for(settings, p, engine) for p in (X, X_PUBLIC)]
    account, public = (p.shape for p in paces)
    assert isinstance(account, Shape) and account.account and not public.account
    assert (account.daily, public.daily) == (15, 40)


# --- the kept state --------------------------------------------------------------------


@pytest.fixture
def account(db):
    return VisitPace(db, shape_for(IsolatedSettings(), X), rng=rng())


def with_visit(pace, now, loads):
    kept = pace.today(now)
    kept.visits = [(now.isoformat(), loads)]
    pace.save(kept, now)


def test_a_day_is_drawn_once_and_every_cycle_reads_the_same_one(account, db):
    noon = START + DAY / 2
    first = account.today(noon).visits
    other = VisitPace(db, account.shape, rng=rng(99))
    assert other.today(noon + timedelta(hours=1)).visits == first
    assert other.today(noon + DAY).day != account.shape and other.load(noon).day == "2027-01-05"


def test_a_visit_ends_when_its_loads_are_spent(account, db):
    now, store = START + DAY / 2, DbThrottleStore(db)
    with_visit(account, now, 2)
    assert account.remaining(now) == 2
    account.check(now)
    for _ in range(2):
        store.log_request(X, now, "search", 200, True)
    with pytest.raises(BetweenVisits):
        account.check(now)


def test_the_day_s_allowance_holds_whatever_the_visit_says(account, db):
    now, store = START + DAY / 2, DbThrottleStore(db)
    with_visit(account, now, 4)
    for hour in range(2, 5):
        store.log_request(X, now - timedelta(hours=hour), "search", 200, True)
    assert account.remaining(now) == 0


def lock_after_a_good_load(account, now):
    account.recorded(OK, now, "")
    return account.recorded(CHALLENGED, now, LOCKED)


def test_a_lock_restarts_the_build_up_lower_after_the_login(account):
    lock = START + DAY * 20
    account.today(START)
    assert lock_after_a_good_load(account, lock) == LOCKED
    kept = account.load(lock)
    assert kept.locked_allowance == 15 and kept.ceiling == 7
    login = lock + DAY * 2
    assert account.logged_in(login)
    kept = account.load(login)
    assert (kept.locked_at, kept.loads, kept.ok_loads) == (None, 0, 0)
    assert allowance(kept, login) == RESTART_LOADS and allowance(kept, login + DAY * 60) == 7


def test_a_lock_still_standing_at_the_first_load_is_not_a_second_lock(account):
    """The owner closed the window without clearing it: that says nothing of the pace."""
    account.today(START)
    lock_after_a_good_load(account, START)
    account.logged_in(START + DAY)
    assert account.recorded(CHALLENGED, START + DAY * 2, LOCKED) == LOCKED
    kept = account.load(START + DAY * 2)
    assert len(kept.locks) == 1 and not kept.stopped
    assert "still locked at the first load" in describe(kept, START + DAY * 2)


def test_a_second_lock_at_the_lowered_pace_stops_the_account(account):
    account.today(START)
    lock_after_a_good_load(account, START)
    account.logged_in(START + DAY)
    now = START + DAY * 2
    said = lock_after_a_good_load(account, now)
    assert MAX_LOCKS == 2 and account.load(now).stopped
    assert PERSON_STEP in said and "--start-over" in said and "log in" not in said
    assert not account.logged_in(now), "a plain login does not bring it back"
    account.logged_in(now, start_over=True)
    kept = account.load(now)
    assert not kept.stopped and kept.locks == [] and kept.ceiling == 15


def test_a_login_with_no_lock_keeps_the_build_up(account):
    account.today(START)
    account.logged_in(START + DAY * 9)
    assert account.load(START + DAY * 9).since == START.isoformat()


def test_signed_out_loads_are_not_the_account_s(db):
    public = VisitPace(db, shape_for(IsolatedSettings(), X_PUBLIC), rng=rng())
    assert public.recorded(CHALLENGED, START, "d") == "d"
    assert read_state(db, X_PUBLIC) is None


def test_describe_gives_the_lock_the_loads_and_the_pace():
    login = datetime(2026, 12, 26, 3, 6, tzinfo=UTC)
    locked = datetime(2026, 12, 26, 18, 5, tzinfo=UTC)
    kept = state(
        login_at=login.isoformat(),
        locked_at=locked.isoformat(),
        loads=36,
        ok_loads=35,
        locked_allowance=15,
        ceiling=7,
    )
    said = describe(kept, locked)
    assert "locked the account on Dec 26 18:05 UTC, after 36 loads since your last login" in said
    assert "at up to 15 a day" in said and "15 h after the login" in said
    assert "logging in alone does not fix it" in said and "restarts at 3 a day, up to 7" in said
    kept.locked_at = (login + timedelta(days=30)).isoformat()
    assert "logging in alone" not in describe(kept, locked)
    kept.stopped = True
    assert "Signed-in reading is off" in describe(kept, locked)


def test_describe_a_working_account():
    said = describe(state(loads=4, visits=[("t", 2), ("u", 1)]), START)
    assert said == (
        "signed in: up to 3 loads a day, building to 15; 3 planned today; "
        "4 loaded since this pace began"
    )
    grown = describe(state(login_at=START.isoformat()), START + DAY * 30)
    assert "up to 15 loads a day; a quiet day today" in grown


# --- weeks of the real schedule --------------------------------------------------------

CYCLE = timedelta(minutes=30)
ACCESS = PageResult(200, "https://x.com/account/access")
EMPTY = PageResult(200, "https://x.com/search")
GOOD = PageResult(
    200,
    "https://x.com/search",
    payloads=[
        Payload(
            "https://x.com/i/api/graphql/a/SearchTimeline?v=1",
            200,
            x_search_payload(x_tweet_classic("1", "$NVDA", x_user_classic("7", "alice"))),
        )
    ],
)
QUERIES = IsolatedSettings().x_queries


class Collector:
    """The collector PC: one scheduled `scrape x` after another, on a clock that jumps."""

    def __init__(self, seed: int = 1, paced: bool = True) -> None:
        self.engine = sqlite_engine()
        self.settings = IsolatedSettings()
        self.clock = Clock(START)
        self.rng = rng(seed)
        self.paced = paced
        self.store = DbThrottleStore(self.engine)
        self.browser = TimedBrowser(self.clock)
        self.loads = self.browser.loads
        self.browser.default = GOOD
        self.universe = make_universe("NVDA")
        self.errors: list[str] = []

    def sleep(self, seconds: float) -> None:
        self.clock.now += timedelta(seconds=seconds)

    def pace(self) -> VisitPace:
        return VisitPace(self.engine, shape_for(self.settings, X), rng=self.rng)

    def policy(self, fired: datetime) -> Policy:
        deadline = cycle_deadline(fired, CYCLE / timedelta(minutes=1))
        if self.paced:
            return policy_for(self.settings, X, deadline)
        # `config.py` as it was on 2026-12-29, and the collector's `.env` with it.
        return Policy(X, 60, 180, 8, 90, 30, 720, 24, 96, (8, 23), "America/Toronto", deadline)

    def fire(self, fired: datetime) -> None:
        self.clock.now = max(self.clock.now, fired) + timedelta(minutes=self.rng.uniform(0, 6))
        throttle = Throttle(
            self.policy(fired),
            self.store,
            clock=self.clock,
            sleep=self.sleep,
            rng=self.rng,
            pace=self.pace() if self.paced else None,
        )
        try:
            throttle.check()
            plan = (
                x_plan(self.settings, x_pages(self.settings, throttle))
                if self.paced
                else XPlan(queries=QUERIES, pages=3, search_share=1.0)
            )
            before = len(self.browser.calls)
            ingestor = Ingestor(self.engine, self.universe, self.clock)
            crawl = XScraper(self.browser, throttle, ingestor, self.engine, plan, self.clock)
            self.errors += crawl.run().errors
            assert len(self.browser.calls) > before
        except ThrottleStop:
            return

    def run(self, days: float) -> None:
        """Every fire for `days`."""
        fired = self.clock.now.replace(minute=0, second=0, microsecond=0) + CYCLE
        end = self.clock.now + DAY * days
        while fired < end:
            self.fire(fired)
            fired += CYCLE
        self.clock.now = end

    def lock(self, within_days: int = 30) -> datetime:
        """X locks the account at its next load; when that was."""
        self.browser.default, seen = ACCESS, len(self.loads)
        for _ in range(within_days):
            self.run(1)
            if len(self.loads) > seen:
                break
        self.browser.default = GOOD
        assert len(self.loads) == seen + 1, "a lock ends the visit"
        return self.loads[-1]

    def login(self) -> bool:
        taken = self.pace().logged_in(self.clock.now)
        return taken and step_taken(self.store, X, self.clock.now)


def per_day(loads: list[datetime], start: datetime, days: int) -> list[int]:
    """Loads on each local day from `start`, days with none included."""
    count = Counter(at.astimezone(TORONTO).date() for at in loads)
    first = start.astimezone(TORONTO).date()
    return [count[first + timedelta(days=d)] for d in range(days)]


def problems(loads: list[datetime], start: datetime, days: int, ceiling: int = 15) -> list[str]:
    """What is wrong with this as one person's use of X; empty when nothing is."""
    daily = per_day(loads, start, days)
    found = []
    if max(daily) > ceiling:
        found.append(f"{max(daily)} loads in a day")
    if max(daily[:2]) > RESTART_LOADS + 1:
        found.append(f"a restart at {max(daily[:2])} loads a day")
    if 0 not in daily:
        found.append("no day off")
    if len(set(daily)) < 4:
        found.append("every day alike")
    gaps = [(b - a) / timedelta(minutes=1) for a, b in itertools.pairwise(loads)]
    if min(gaps) < 0.75:
        found.append("two loads within 45 s")
    # A visit is loads under an hour apart; the rest of a waking day is not on X.
    visits = 1 + sum(gap > 60 for gap in gaps)
    if visits > 6 * days:
        found.append("more than six visits a day")
    waking = [gap for gap in gaps if gap < 9 * 60]
    if max(waking) < 120:
        found.append("never two hours away")
    return found


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_weeks_of_x_look_like_one_person(seed):
    pc = Collector(seed)
    pc.run(42)
    assert problems(pc.loads, START, 42) == []
    daily = per_day(pc.loads, START, 42)
    assert 3 <= sum(daily[14:]) / 28 <= 12, "still collecting, and far under the ceiling"
    hours = {at.astimezone(TORONTO).hour for at in pc.loads}
    assert min(hours) >= 8 and max(hours) < 23 and len(hours) >= 10, "at varying times"


def test_the_old_settings_fail_the_same_test():
    pc = Collector(paced=False)
    pc.run(14)
    found = problems(pc.loads, START, 14)
    assert "no day off" in found and "never two hours away" in found
    assert any("loads in a day" in p for p in found)
    assert any(p.startswith("a restart at") for p in found)


def test_nothing_loads_from_a_lock_until_the_login_and_then_it_starts_slowly_and_lower():
    pc = Collector()
    pc.run(12)
    locked = pc.lock()
    before = len(pc.loads)
    pc.run(14)
    assert len(pc.loads) == before, "not one retry in two weeks"
    assert "until the step is taken" in _skip(pc)

    login = pc.clock.now
    assert pc.login() and login - locked > DAY * 13
    pc.run(28)
    after = pc.loads[before:]
    daily = per_day(after, login, 28)
    assert max(daily[:3]) <= RESTART_LOADS + 1
    assert max(daily) <= 7, "settled at a lower pace than the one that was locked"
    assert sum(daily) > 28, "and it does come back"


def test_a_second_lock_ends_it_until_the_owner_says_otherwise():
    pc = Collector()
    pc.run(4)
    pc.lock()
    pc.login()
    pc.run(4)
    pc.lock()
    before = len(pc.loads)
    assert not pc.login()
    pc.run(14)
    assert len(pc.loads) == before
    pc.pace().logged_in(pc.clock.now, start_over=True)
    step_taken(pc.store, X, pc.clock.now)
    pc.run(7)
    assert len(pc.loads) > before


def _skip(pc: Collector) -> str:
    throttle = Throttle(
        Policy(X, 0, 0, 100, 100), pc.store, clock=pc.clock, sleep=pc.sleep, pace=pc.pace()
    )
    with pytest.raises(ThrottleStop) as stop:
        throttle.check()
    return str(stop.value)


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_quiet_days_never_read_as_a_drought(seed):
    """A month with quiet days in it, and an empty cycle after every one."""
    pc = Collector(seed)
    pc.run(3)
    quiet = 0
    for _ in range(27):
        seen = len(pc.loads)
        pc.run(1)
        if len(pc.loads) > seen:
            continue
        quiet += 1
        pc.browser.default, seen = EMPTY, len(pc.loads)
        while len(pc.loads) == seen:
            pc.run(1 / 48)
        pc.browser.default = GOOD
    assert quiet and not any("captured anything" in e for e in pc.errors)


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_x_really_broken_is_still_an_error_within_days(seed):
    pc = Collector(seed)
    pc.run(5)
    assert pc.errors == []
    pc.browser.default = EMPTY
    pc.run(7)
    assert any("no X load has captured anything" in e for e in pc.errors)
