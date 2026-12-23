"""`checks/dashboard_blocked_span.py`: the measure behind `dashboard-shows-blocked.toml`."""

from __future__ import annotations

import importlib.util
from pathlib import Path

SPAN = Path(__file__).resolve().parent.parent / "checks" / "dashboard_blocked_span.py"


def load_span():
    spec = importlib.util.spec_from_file_location("dashboard_blocked_span", SPAN)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_blocked_platforms_read_psql_unaligned_rows():
    span = load_span()
    assert span.blocked_platforms("reddit\nx\n\n") == {"reddit", "x"}
    assert span.blocked_platforms("") == set()


def test_flagged_platforms_are_the_snapshot_rows_marked_blocked():
    span = load_span()
    snapshot = {
        "platforms": [
            {"platform": "reddit", "blocked": True},
            {"platform": "x", "blocked": False},
            {"platform": "bluesky"},  # a dashboard from before the field: not flagged
        ]
    }
    assert span.flagged_platforms(snapshot) == {"reddit"}
    assert span.flagged_platforms({}) == set()
