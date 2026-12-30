"""When X may be read, and how much: a few visits a day, never the same day twice.

The throttle spaces page loads and caps them; on its own, with a cycle every 30 minutes,
that made the same small burst thirty times a day, every day. A `VisitPace` sits in front
of it (`Throttle(pace=...)`) and decides which cycles may touch X at all:

- **A day is drawn once**, at its first cycle: how many loads (`day_total`: some days
  none, some a handful, most between half the allowance and all of it), split into short
  visits at random times with hours between them (`draw_visits`). It is kept in
  `crawl_state`, so every cycle of the day works from one plan. A visit missed because the
  PC was off is not made up.
- **The account** (`X`, the signed-in searches) starts again slowly: `RESTART_LOADS` a day,
  building to the allowance over `RAMP_DAYS`. A lock starts it over after the owner's
  `login x`, for good at a lower ceiling (`lowered`). `MAX_LOCKS` locks and it is stopped:
  slowing down did not help, and only the owner can say whether to go on.
- **Signed-out reading** (`X_PUBLIC`, the profile timelines) has the same irregular days
  and no ramp: there is no account to lock.

What the locks of December 2026 say about the numbers: nothing exact. About 77 loads a day
ran from 2026-10-04 to 2026-11-08 without one lock, and then the same pace was locked after
237, 82 and 35 loads. So the pace alone was not the cause, and a slower one is a precaution
rather than a known cure. That is why a lock at the lowered pace stops the account instead
of lowering it again, and why nothing here tells the owner that the pace is to blame.
"""

from __future__ import annotations

import json
import random
import secrets
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy.engine import Engine

from social_scraper.config import Settings
from social_scraper.db import repository
from social_scraper.db.throttle_store import DbThrottleStore
from social_scraper.models import X, X_PUBLIC
from social_scraper.throttle import CHALLENGED, OK, PERSON_STEP, ThrottleStop, ThrottleStore

STATE_PREFIX = "x:pace:"
# Signed-in loads a day right after a restart, and the days it takes to build back up.
RESTART_LOADS = 3
RAMP_DAYS = 10
# Locks under this pace, each on an account that had been loading pages, that stop it.
MAX_LOCKS = 2
# How long after its start a visit may still load pages: two cycles of 30 minutes, since a
# cycle starts up to six minutes late and stops loading after three quarters of its time.
VISIT_WINDOW = timedelta(minutes=75)
# Shares of days with no load at all, and with only a handful.
QUIET_SHARE = 0.15
LIGHT_SHARE = 0.2
# A lock this soon after a login means logging in is not what fixes it.
SOON = timedelta(days=7)
START_OVER = "uv run social-scraper login x --start-over"


class BetweenVisits(ThrottleStop):
    """No visit is due now. Callers skip the platform for this cycle."""


@dataclass(frozen=True)
class Shape:
    """How one platform's days are drawn."""

    platform: str
    daily: int
    visit: tuple[int, int]
    gap: timedelta
    hours: tuple[int, int] | None
    timezone: str
    account: bool


@dataclass
class PaceState:
    """What `crawl_state` keeps for one platform. Times are ISO, in UTC."""

    # Where the build-up counts from: the first cycle, or the login after a lock.
    since: str
    # The most loads a day the build-up reaches: the setting, or less after a lock.
    ceiling: int
    lowered: int | None = None
    login_at: str | None = None
    # Loads since `login_at` (or `since`), and how many of them X answered.
    loads: int = 0
    ok_loads: int = 0
    # The lock now waiting on the owner; None while there is none.
    locked_at: str | None = None
    locked_allowance: int = 0
    # Locks that count against the pace (`VisitPace._lock`).
    locks: list[str] = field(default_factory=list)
    stopped: bool = False
    day: str = ""
    # The day's visits, as `(start, loads)`.
    visits: list[tuple[str, int]] = field(default_factory=list)


def allowance(state: PaceState, now: datetime, account: bool = True) -> int:
    """The most loads allowed in a day right now."""
    if not account:
        return state.ceiling
    start = min(RESTART_LOADS, state.ceiling)
    days = max((now - datetime.fromisoformat(state.since)) / timedelta(days=1), 0.0)
    return start + int((state.ceiling - start) * min(days / RAMP_DAYS, 1.0))


def lowered_ceiling(ceiling: int, allowed: int) -> int:
    """The ceiling after a lock: half of it, and always under the pace that was locked."""
    return max(1, min(ceiling // 2, allowed - 1))


def day_total(allowed: int, rng: random.Random) -> int:
    """How many loads today gets, out of the `allowed` most."""
    kind = rng.random()
    if allowed <= 0 or kind < QUIET_SHARE:
        return 0
    if kind < QUIET_SHARE + LIGHT_SHARE:
        return rng.randint(1, max(1, allowed // 4))
    return rng.randint((allowed + 1) // 2, allowed)


def day_bounds(
    hours: tuple[int, int] | None, timezone: str, now: datetime
) -> tuple[date, datetime, datetime]:
    """The active day `now` belongs to: its date and its first and last moment."""
    start, end = hours or (0, 24)
    local = now.astimezone(ZoneInfo(timezone))
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
    if end <= start:  # a window over midnight belongs to the day it opened
        if local.hour < end:
            midnight -= timedelta(days=1)
        end += 24
    return midnight.date(), midnight + timedelta(hours=start), midnight + timedelta(hours=end)


def draw_visits(
    shape: Shape, total: int, opens: datetime, closes: datetime, rng: random.Random
) -> list[tuple[str, int]]:
    """`total` loads as visits at random times, their starts at least `shape.gap` apart.

    A day too short for that many visits gets fewer, and so fewer loads."""
    span = closes - opens - VISIT_WINDOW
    most = int(span / shape.gap) + 1
    sizes: list[int] = []
    while total > 0 and len(sizes) < most:
        sizes.append(min(total, rng.randint(*shape.visit)))
        total -= sizes[-1]
    slack = span - shape.gap * max(len(sizes) - 1, 0)
    offsets = sorted(rng.random() for _ in sizes)
    return [
        ((opens + slack * at + shape.gap * i).astimezone(UTC).isoformat(), size)
        for i, (at, size) in enumerate(zip(offsets, sizes, strict=True))
    ]


def due_visit(visits: Sequence[tuple[str, int]], now: datetime) -> tuple[datetime, int] | None:
    """The visit whose window `now` is in, if any."""
    for start, size in visits:
        at = datetime.fromisoformat(start)
        if at <= now < at + VISIT_WINDOW:
            return at, size
    return None


def _when(iso: str) -> str:
    return f"{datetime.fromisoformat(iso):%b %d %H:%M} UTC"


def describe(state: PaceState, now: datetime) -> str:
    """The account's state for the owner: the lock, the loads since the login, the pace."""
    since = "since your last login" if state.login_at else "since this pace began"
    if state.locked_at is None:
        building = (
            f", building to {state.ceiling}" if allowance(state, now) < state.ceiling else ""
        )
        today = sum(size for _, size in state.visits)
        planned = f"{today} planned today" if today else "a quiet day today"
        return (
            f"signed in: up to {allowance(state, now)} loads a day{building}; {planned}; "
            f"{state.loads} loaded {since}"
        )
    text = (
        f"X locked the account on {_when(state.locked_at)}, after {state.loads} loads {since}, "
        f"at up to {state.locked_allowance} a day"
    )
    if state.login_at:
        held = datetime.fromisoformat(state.locked_at) - datetime.fromisoformat(state.login_at)
        if state.ok_loads == 0:
            text += ". It was still locked at the first load after that login"
        elif held < SOON:
            text += (
                f". That is {held / timedelta(hours=1):.0f} h after the login: it locked again "
                "soon after, so logging in alone does not fix it"
            )
    if state.stopped:
        return (
            f"{text}. Signed-in reading is off: X locked the account at the lowered pace too, "
            "so slowing down is not enough. Signed-out reading goes on"
        )
    restart = min(RESTART_LOADS, state.ceiling)
    return f"{text}. After your login it restarts at {restart} a day, up to {state.ceiling}"


class VisitPace:
    """One platform's visits, kept in `crawl_state` (module docstring)."""

    def __init__(
        self,
        engine: Engine,
        shape: Shape,
        store: ThrottleStore | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self.engine = engine
        self.shape = shape
        self.store = store or DbThrottleStore(engine)
        self.rng = rng or secrets.SystemRandom()

    def load(self, now: datetime) -> PaceState:
        """The kept state, or a fresh one, with the ceiling the settings allow today."""
        state = read_state(self.engine, self.shape.platform)
        if state is None:
            state = PaceState(since=now.isoformat(), ceiling=self.shape.daily)
        state.ceiling = min(self.shape.daily, state.lowered or self.shape.daily)
        return state

    def save(self, state: PaceState, now: datetime) -> None:
        with self.engine.begin() as conn:
            key = STATE_PREFIX + self.shape.platform
            repository.set_state(conn, key, json.dumps(asdict(state)), now)

    def today(self, now: datetime) -> PaceState:
        """The state with today's visits in it, drawn now if this is the day's first look."""
        state = self.load(now)
        day, opens, closes = day_bounds(self.shape.hours, self.shape.timezone, now)
        if state.day != day.isoformat():
            total = day_total(allowance(state, now, self.shape.account), self.rng)
            state.day = day.isoformat()
            state.visits = draw_visits(self.shape, total, opens, closes, self.rng)
            self.save(state, now)
        return state

    def remaining(self, now: datetime) -> int:
        """Loads left in the visit due now, within the allowance of the last 24 hours."""
        state = self.today(now)
        visit = due_visit(state.visits, now)
        if visit is None or state.stopped:
            return 0
        start, size = visit
        platform = self.shape.platform
        day = self.store.count_since(platform, now - timedelta(days=1))
        left = allowance(state, now, self.shape.account) - day
        return max(0, min(size - self.store.count_since(platform, start), left))

    def check(self, now: datetime) -> None:
        """Raise `BetweenVisits` unless a visit is due and has loads left."""
        if self.remaining(now) <= 0:
            raise BetweenVisits(f"{self.shape.platform}: between visits, nothing due now")

    def recorded(self, outcome: str, now: datetime, detail: str) -> str:
        """Count a load, and act on a lock. Returns the detail to report for it."""
        if not self.shape.account:
            return detail
        state = self.load(now)
        state.loads += 1
        state.ok_loads += outcome == OK
        if outcome == CHALLENGED:
            detail = self._lock(state, now, detail)
        self.save(state, now)
        return detail

    def _lock(self, state: PaceState, now: datetime, detail: str) -> str:
        """Lower the pace for a lock, or stop at `MAX_LOCKS`.

        A lock on an account that has not loaded a page since the login is the old lock
        still standing, so it says nothing about the pace and is not counted."""
        allowed = allowance(state, now)
        state.locked_at, state.locked_allowance = now.isoformat(), allowed
        if state.ok_loads == 0:
            return detail
        state.locks.append(now.isoformat())
        state.lowered = state.ceiling = lowered_ceiling(state.ceiling, allowed)
        if len(state.locks) < MAX_LOCKS:
            return detail
        state.stopped = True
        said = detail.partition(PERSON_STEP)[0]
        return (
            f"{said}{PERSON_STEP} decide whether X goes on -- it locked the account at the "
            f"lowered pace too, so signed-in reading is off. `{START_OVER}` tries again"
        )

    def logged_in(self, now: datetime, start_over: bool = False) -> bool:
        """The owner ran `login x`: start the build-up over if it follows a lock. False
        when the account is stopped, which only `start_over` lifts."""
        state = self.load(now)
        if state.stopped and not start_over:
            return False
        if start_over:
            state.locks, state.lowered, state.stopped = [], None, False
        if state.locked_at or start_over:
            state.since, state.day, state.visits = now.isoformat(), "", []
        state.locked_at = None
        state.login_at, state.loads, state.ok_loads = now.isoformat(), 0, 0
        self.save(state, now)
        return True


def read_state(engine: Engine, platform: str) -> PaceState | None:
    """`platform`'s kept state, or None before its first cycle."""
    with engine.connect() as conn:
        kept = repository.get_state(conn, STATE_PREFIX + platform)
    if kept is None:
        return None
    state = PaceState(**json.loads(kept))
    state.visits = [(start, size) for start, size in state.visits]
    return state


def shape_for(settings: Settings, platform: str) -> Shape:
    account = platform == X
    return Shape(
        platform=platform,
        daily=settings.x_account_daily_budget if account else settings.x_public_daily_budget,
        visit=(2, 4) if account else (2, 6),
        gap=timedelta(hours=2.5) if account else timedelta(hours=1.5),
        hours=settings.x_hours,
        timezone=settings.scraper_timezone,
        account=account,
    )


def pace_for(settings: Settings, platform: str, engine: Engine) -> VisitPace | None:
    """The visits of X, signed in or out; None for a platform read on every cycle."""
    if platform not in (X, X_PUBLIC):
        return None
    return VisitPace(engine, shape_for(settings, platform))
