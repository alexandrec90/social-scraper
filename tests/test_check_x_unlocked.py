"""`checks/x_unlocked_span.py`: the measure behind `x-stays-unlocked.toml`."""

from __future__ import annotations

import importlib.util
import json
import tomllib
from datetime import UTC, datetime
from pathlib import Path

import pytest

CHECKS = Path(__file__).resolve().parent.parent / "checks"
LOGIN = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
DAY = 86_400


def load_span():
    spec = importlib.util.spec_from_file_location("x_unlocked_span", CHECKS / "x_unlocked_span.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def output(load_days, locked=0, login=LOGIN, **pace):
    """What psql prints for signed-in loads `load_days` days after the login."""
    state = {"login_at": login.isoformat(), **pace} if login else {}
    return json.dumps(
        {
            "pace": json.dumps(state) if state else None,
            "loads": [LOGIN.timestamp() + d * DAY for d in load_days],
            "locked": locked,
        }
    )


def passes(measured):
    bounds = tomllib.loads((CHECKS / "x-stays-unlocked.toml").read_text("utf-8"))["measure"]
    return all(
        rule.get("min", float("-inf")) <= measured[name] <= rule.get("max", float("inf"))
        for name, rule in bounds.items()
    )


def test_two_weeks_of_loads_and_no_lock_pass():
    measured = load_span().measures(output(range(15)))
    assert measured == {"days_in_use": 14, "locked": 0}
    assert passes(measured)


def test_a_quiet_day_still_counts():
    assert passes(load_span().measures(output([0, 1, 3, 4, 5, 7, 8, 9, 10, 11, 13, 14])))


@pytest.mark.parametrize(
    "found",
    [
        output(range(14)),  # thirteen days
        output([]),  # logged in, then never loaded
        output([0, 1, 30]),  # paused for a month between loads
        output(range(-30, 1)),  # loads from before the login
        output(range(40), login=None),  # no login recorded
        output(range(15), locked=1),
        output(range(15), stopped=True),
    ],
)
def test_a_paused_skipped_or_locked_x_does_not_pass(found):
    assert not passes(load_span().measures(found))


def test_unexpected_output_raises():
    with pytest.raises(ValueError):
        load_span().measures("")
